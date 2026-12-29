// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package alive_test

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"time"

	"github.com/onsi/gomega/gexec"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// kubelet asks a probe as the kubelet does, which waits a second for the answer.
func kubelet(cfg *rest.Config, path string) error {
	c, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return err
	}
	defer c.CloseIdleConnections()
	c.Timeout = time.Second
	resp, err := c.Get(cfg.Host + path)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s: %s: %s", path, resp.Status, body)
	}
	return nil
}

// program is a controller of core, on one API server.
type program struct {
	name string
	// server is that of its API, through api, and lease its leader election.
	server func() (api *rest.Config, admin client.Client)
	lease  client.ObjectKey
	args   func(kubeconfig string) []string
}

var programs = []program{
	{name: "ectobase-controller-manager", lease: client.ObjectKey{Namespace: "default", Name: "ectobase-controller-manager.ectobase.dev"},
		server: func() (*rest.Config, client.Client) { return central.Config, central.Client },
		args:   func(string) []string { return []string{"--leader-election-namespace=default"} }},
	{name: "ectobase-cell-scheduler", lease: client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler},
		server: func() (*rest.Config, client.Client) { return cell.SchedulerConfig(), cellAdmin() },
		args:   func(k string) []string { return []string{"--cell-kubeconfig=" + k} }},
	{name: "ectobase-cell-controller-manager", lease: client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseControllerManager},
		server: func() (*rest.Config, client.Client) { return cell.ControllerManagerConfig(), cellAdmin() },
		args:   func(k string) []string { return []string{"--cell-kubeconfig=" + k} }},
}

func cellAdmin() client.Client {
	GinkgoHelper()
	c, err := client.New(cell.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	return c
}

// start starts p at an API server at api, which is away, and expects it to live.
func (p program) start(ctx SpecContext, api *rest.Config) (session *gexec.Session, alive func(Gomega)) {
	GinkgoHelper()
	binary, err := gexec.Build("github.com/ectobase/ectobase/cmd/" + p.name)
	Expect(err).NotTo(HaveOccurred())
	_, admin := p.server()
	lease := &coordinationv1.Lease{}
	lease.Namespace, lease.Name = p.lease.Namespace, p.lease.Name
	Expect(client.IgnoreNotFound(admin.Delete(ctx, lease))).To(Succeed())

	kubeconfig, probes := testenv.WriteKubeconfig(api), testenv.ProbeAddress()
	cmd := exec.Command(binary, append(p.args(kubeconfig), "--metrics-bind-address=0", "--health-probe-bind-address="+probes)...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	session, err = gexec.Start(cmd, GinkgoWriter, GinkgoWriter)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { session.Kill().Wait(10 * time.Second) })
	alive = func(g Gomega) {
		g.Expect(session.ExitCode()).To(Equal(-1), "it ended by itself")
		g.Expect(kubelet(&rest.Config{Host: "http://" + probes}, "/healthz")).To(Succeed())
	}
	// The kubelet restarts it after three failures, 10 seconds apart.
	Eventually(alive).WithTimeout(10 * time.Second).Should(Succeed())
	Consistently(alive).WithTimeout(5 * time.Second).Should(Succeed())
	return session, alive
}

// staysAlive starts p while its API server is away. Then back brings the server, and p has to
// lead without a restart.
func (p program) staysAlive(ctx SpecContext, api *rest.Config, back func()) {
	GinkgoHelper()
	session, alive := p.start(ctx, api)
	back()
	_, admin := p.server()
	lease := &coordinationv1.Lease{}
	Eventually(func(g Gomega) {
		g.Expect(session.ExitCode()).To(Equal(-1), "it ended by itself")
		g.Expect(admin.Get(ctx, p.lease, lease)).To(Succeed())
		g.Expect(lease.Spec.HolderIdentity).To(HaveValue(Not(BeEmpty())))
	}).WithTimeout(90 * time.Second).Should(Succeed())
	alive(Default)
}

var _ = Describe("a controller whose API server is away", func() {
	for _, p := range programs {
		Describe(p.name, func() {
			It("lives while the server takes connections and never answers, and leads once it does", func(ctx SpecContext) {
				api, _ := p.server()
				proxy := testenv.NewProxy(api, testenv.Stalled)
				p.staysAlive(ctx, proxy.Config(api), func() { proxy.Set(testenv.Through) })
			})
			It("ends when it is told to while the server is away", func(ctx SpecContext) {
				api, _ := p.server()
				session, _ := p.start(ctx, testenv.NewProxy(api, testenv.Stalled).Config(api))
				// After its grace period, 30 seconds, the kubelet kills it.
				Eventually(session.Terminate()).WithTimeout(15 * time.Second).Should(gexec.Exit())
			})
			It("lives while nobody listens there, and leads once the server does", func(ctx SpecContext) {
				api, _ := p.server()
				address := testenv.ProbeAddress()
				at := rest.CopyConfig(api)
				at.Host = "https://" + address
				p.staysAlive(ctx, at, func() { testenv.NewProxyAt(address, api, testenv.Through) })
			})
		})
	}

	It("lives while the kube-apiserver has not seen the ectobase API yet, and leads once it is there", func(ctx SpecContext) {
		central.WithoutAPI()
		back := central.StartAPI
		DeferCleanup(func() {
			if back != nil {
				back()
			}
		})
		programs[0].staysAlive(ctx, central.Config, func() { back(); back = nil })
	})
})
