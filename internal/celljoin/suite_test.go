// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celljoin_test

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	"github.com/ectobase/ectobase/internal/centralmanager"
	"github.com/ectobase/ectobase/internal/testenv"
)

// certificateLife is that of the certificates the suite's signer signs: short, so that a
// spec sees them renewed.
const certificateLife = 15 * time.Second

// central is the suite's central with its controller manager, admin its administrator.
var (
	central    *testenv.Central
	admin      kubernetes.Interface
	kubeconfig string
)

func TestCellJoin(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Cell Join Suite")
}

var _ = BeforeSuite(func(ctx context.Context) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	server, err := gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-apiserver")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(gexec.CleanupBuildArtifacts)
	testenv.UseAPIServer(server)
	scheme := testenv.Scheme()
	central = testenv.StartCentral(scheme)
	admin = kubernetes.NewForConfigOrDie(central.Config)
	kubeconfig = testenv.WriteKubeconfig(central.Config)
	testenv.CellClusterRole(ctx, central.Client)
	testenv.CreateCellNamespaces(ctx, central.Client, testenv.CellClusterRoleName)

	mgr, err := ctrl.NewManager(central.Config, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		Cache: centralmanager.CacheOptions(centralmanager.Options{})})
	Expect(err).NotTo(HaveOccurred())
	Expect(centralmanager.Assemble(mgr, centralmanager.Options{})).To(Succeed())
	testenv.RunManager(mgr)
	signing, stop := context.WithCancel(context.Background())
	DeferCleanup(stop)
	go central.Clients.SignRequests(signing, admin, certificateLife)
})

// join runs hack/cell-join.sh for cell, and is the Secret it prints.
func join(ctx context.Context, cell string, options ...string) *corev1.Secret {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, filepath.Join("..", "..", "hack", "cell-join.sh"), append(options, cell)...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig, "PATH="+os.Getenv("KUBEBUILDER_ASSETS")+":"+os.Getenv("PATH"))
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, GinkgoWriter
	Expect(cmd.Run()).To(Succeed())
	s := &corev1.Secret{}
	Expect(yaml.UnmarshalStrict(out.Bytes(), s)).To(Succeed())
	return s
}

// tokenConfig reaches central with the join token of s alone.
func tokenConfig(s *corev1.Secret) *rest.Config {
	return &rest.Config{Host: string(s.Data["server"]), TLSClientConfig: rest.TLSClientConfig{CAData: s.Data["ca.crt"]}, BearerToken: string(s.Data["token"])}
}
