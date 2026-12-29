// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package alive_test

import (
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase/internal/charttest"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const chart = "../../deploy/helm/ectobase"

var _ = Describe("an ectobase-apiserver whose etcd is away", func() {
	// probe is a probe of the chart.
	probe := func(name string, values ...string) string {
		GinkgoHelper()
		d := charttest.Find(GinkgoTB(), charttest.Render(GinkgoTB(), chart, values...), "Deployment", charttest.Release+"-apiserver")
		path, _, err := unstructured.NestedString(charttest.Container(GinkgoTB(), d, "apiserver"), name, "httpGet", "path")
		Expect(err).NotTo(HaveOccurred())
		return path
	}
	for mode, start := range map[string]func(etcd *testenv.Proxy) (api *rest.Config, values []string){
		"central": func(etcd *testenv.Proxy) (*rest.Config, []string) {
			r := testenv.CentralReplicaOn("http://" + etcd.Address())
			c := r.Config("", "")
			c.WrapTransport = nil // nobody, as the kubelet
			c.CertFile, c.KeyFile, c.CertData, c.KeyData = "", "", nil, nil
			return c, nil
		},
		"cell": func(etcd *testenv.Proxy) (*rest.Config, []string) {
			return cell.StartReplica(testenv.WithEtcd("http://" + etcd.Address())).AnonymousConfig(), []string{"-f", chart + "/ci/cell-values.yaml"}
		},
	} {
		for how, away := range map[string]testenv.ProxyMode{"never answers": testenv.Stalled, "refuses": testenv.Cut} {
			It(fmt.Sprintf("lives on in %s, not ready, while etcd %s, and is ready again after it", mode, how), func() {
				at := map[string]string{"central": central.EtcdURL(), "cell": cell.EtcdURL}[mode]
				etcd := testenv.NewProxy(&rest.Config{Host: at}, testenv.Through)
				api, values := start(etcd)
				live, ready := probe("livenessProbe", values...), probe("readinessProbe", values...)
				Eventually(func() error { return kubelet(api, ready) }).Should(Succeed())
				Expect(kubelet(api, live)).To(Succeed())

				etcd.Set(away)
				Eventually(func() error { return kubelet(api, ready) }).ShouldNot(Succeed())
				Consistently(func() error { return kubelet(api, live) }).WithTimeout(5 * time.Second).Should(Succeed())

				etcd.Set(testenv.Through)
				Eventually(func() error { return kubelet(api, ready) }).Should(Succeed())
			})
		}
	}
})
