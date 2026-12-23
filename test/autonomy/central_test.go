// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package autonomy_test

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	utilsenvtest "github.com/ironcore-dev/ironcore/utils/envtest"
	utilapiserver "github.com/ironcore-dev/ironcore/utils/envtest/apiserver"
	"github.com/onsi/gomega/gexec"
	clientv3 "go.etcd.io/etcd/client/v3"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// centralPlane is central as three processes: a kube-apiserver, the
// ectobase-apiserver it aggregates, and ectobase-controller-manager with every
// central controller. stop ends all three and start runs them again, on the
// same ports and certificates, as after an outage. testenv.Start cannot do
// that: its kube-apiserver ends with the suite.
//
// Their etcd runs on. It is the witness of an outage: whatever had reached
// central would be in it.
type centralPlane struct {
	client.Client
	cfg *rest.Config

	env         *envtest.Environment
	ext         *utilsenvtest.EnvironmentExtensions
	api         *utilapiserver.APIServer
	controllers *gexec.Session
	bin         struct{ apiserver, controllers string }
	kubeconfig  string

	etcd *clientv3.Client
	// writes are the keys written to central's etcd since it was stopped;
	// ending seen closes it.
	writes chan string
	seen   context.CancelFunc
}

// startCentral starts central until the suite ends.
func startCentral() *centralPlane {
	GinkgoHelper()
	c := &centralPlane{}
	var err error
	c.bin.apiserver, err = gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-apiserver")
	Expect(err).NotTo(HaveOccurred())
	c.bin.controllers, err = gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-controller-manager")
	Expect(err).NotTo(HaveOccurred())

	root, err := filepath.Abs("../..")
	Expect(err).NotTo(HaveOccurred())
	// The kube-apiserver would wait for its clients' watches; after this it is
	// killed.
	c.env = &envtest.Environment{ControlPlaneStopTimeout: time.Second}
	c.ext = &utilsenvtest.EnvironmentExtensions{
		APIServiceDirectoryPaths:       []string{filepath.Join(root, "config", "apiservice")},
		ErrorIfAPIServicePathIsMissing: true,
	}
	// A port that some client's connection cannot take while central is down.
	c.ext.APIServiceInstallOptions.LocalServingHost, c.ext.APIServiceInstallOptions.LocalServingPort = "127.0.0.1", reservedPort()
	kube := c.env.ControlPlane.GetAPIServer()
	kube.Address, kube.Port = "127.0.0.1", strconv.Itoa(reservedPort())
	kube.Out, kube.Err = io.Discard, io.Discard
	// With a directory of its own it keeps its certificates and the key of the
	// tokens it issued.
	kube.CertDir, err = os.MkdirTemp("", "ectobase-central-")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(os.RemoveAll, kube.CertDir)
	// As testenv.Start: the aggregated server learns the caller's UID.
	kube.Configure().Set("requestheader-uid-headers", "X-Remote-Uid")

	c.cfg, err = utilsenvtest.StartWithExtensions(c.env, c.ext)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() {
		// In the order of stop. A kill is reported as an error.
		c.stopControllers()
		_ = c.env.ControlPlane.GetAPIServer().Stop()
		if c.api != nil {
			_ = c.api.Stop()
		}
		_ = c.env.Stop()
	})
	c.cfg.Host = strings.TrimSuffix(c.cfg.Host, "/") // testenv.HTTPDo appends a path
	c.cfg.QPS, c.cfg.Burst = 200, 400
	c.kubeconfig = testenv.WriteKubeconfig(c.cfg)
	c.etcd, err = clientv3.New(clientv3.Config{Endpoints: []string{c.env.ControlPlane.Etcd.URL.String()}, DialTimeout: 10 * time.Second})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(c.etcd.Close)

	c.startAPI()
	c.Client, err = client.New(c.cfg, client.Options{Scheme: testenv.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	return c
}

// reservedPort is a free port below the range that outgoing connections use.
func reservedPort() int {
	GinkgoHelper()
	for range 100 {
		port := 20000 + rand.IntN(12000)
		if l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port)); err == nil {
			Expect(l.Close()).To(Succeed())
			return port
		}
	}
	Fail("no free port")
	return 0
}

// startAPI starts the ectobase-apiserver behind the running kube-apiserver, and
// returns once that serves its groups.
func (c *centralPlane) startAPI() {
	GinkgoHelper()
	var err error
	at := c.ext.APIServiceInstallOptions
	c.api, err = utilapiserver.New(c.cfg, utilapiserver.Options{
		Command:     []string{c.bin.apiserver},
		Args:        utilapiserver.ProcessArgs{"mode": {"central"}},
		ETCDServers: []string{c.env.ControlPlane.Etcd.URL.String()},
		Host:        at.LocalServingHost, Port: at.LocalServingPort, CertDir: at.LocalServingCertDir,
		Stdout: io.Discard, Stderr: GinkgoWriter, // stdout is the audit log
		HealthTimeout: time.Minute,
	})
	Expect(err).NotTo(HaveOccurred())
	Expect(c.api.Start()).To(Succeed())
	Eventually(func(g Gomega) {
		for _, group := range []string{"compute", "networking", "runtime", "storage"} {
			code, body, err := testenv.HTTPDo(c.cfg, http.MethodGet, "/apis/"+group+".ectobase.dev/v1alpha1")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(code).To(Equal(http.StatusOK), "%s: %s", group, body)
		}
	}).WithTimeout(time.Minute).Should(Succeed())
}

// startControllers runs ectobase-controller-manager with short timings.
func (c *centralPlane) startControllers() {
	GinkgoHelper()
	cmd := exec.Command(c.bin.controllers,
		"--leader-elect=false", "--metrics-bind-address=0", "--health-probe-bind-address=0",
		"--cell-lease-duration-max="+cellLease.String(), "--cell-grace="+cellGrace.String(), "--max-clock-skew="+maxClockSkew.String(),
		"--cell-health-deadline=10s", "--advance-backoff=2s", "--max-advance-backoff=10s")
	cmd.Env = append(os.Environ(), "KUBECONFIG="+c.kubeconfig)
	var err error
	c.controllers, err = gexec.Start(cmd, io.Discard, GinkgoWriter)
	Expect(err).NotTo(HaveOccurred())
}

func (c *centralPlane) stopControllers() {
	GinkgoHelper()
	if c.controllers != nil {
		c.controllers.Terminate()
		select {
		case <-c.controllers.Exited:
		case <-time.After(5 * time.Second):
			c.controllers.Kill()
		}
		Eventually(c.controllers.Exited).WithTimeout(10 * time.Second).Should(BeClosed())
	}
}

// stop ends central's three processes, and has its etcd report every key that
// is written from then on.
func (c *centralPlane) stop(ctx context.Context) {
	GinkgoHelper()
	c.stopControllers()
	_ = c.env.ControlPlane.GetAPIServer().Stop()
	Expect(c.api.Stop()).To(Succeed())
	exited, _ := c.api.Exited()
	Expect(exited).To(BeTrue())
	Eventually(c.up).WithTimeout(10 * time.Second).Should(BeFalse())

	resp, err := c.etcd.Get(ctx, "/", clientv3.WithLimit(1))
	Expect(err).NotTo(HaveOccurred())
	watched, cancel := context.WithCancel(context.Background())
	c.writes, c.seen = make(chan string, 1000), cancel
	changes := c.etcd.Watch(watched, "", clientv3.WithPrefix(), clientv3.WithRev(resp.Header.Revision+1))
	go func() {
		defer close(c.writes)
		for r := range changes {
			if r.Err() != nil && watched.Err() == nil {
				c.writes <- "the watch of central's etcd ended: " + r.Err().Error()
			}
			for _, e := range r.Events {
				// Keys on an etcd lease (kube-apiserver's own address) run out by themselves.
				if e.Type == clientv3.EventTypePut || !strings.HasPrefix(string(e.Kv.Key), "/registry/masterleases/") {
					c.writes <- string(e.Kv.Key)
				}
			}
		}
	}()
}

// expectUntouched: nothing answers at central's ports, and nothing was written
// to its etcd since stop.
func (c *centralPlane) expectUntouched() {
	GinkgoHelper()
	Expect(c.up()).To(BeFalse(), "central is stopped")
	Expect(c.controllers.ExitCode()).NotTo(Equal(-1), "its controllers have exited")
	Expect(c.writes).To(BeEmpty(), "keys written while central was stopped")
}

// start runs central again after a stop. It first checks that nothing reached
// it.
func (c *centralPlane) start(ctx context.Context) {
	GinkgoHelper()
	c.expectUntouched()
	c.seen()
	Expect(c.env.ControlPlane.GetAPIServer().Start()).To(Succeed())
	c.startAPI()
	c.startControllers()
}

// up reports whether one of central's API servers takes connections.
func (c *centralPlane) up() bool {
	kube, api := c.env.ControlPlane.GetAPIServer().SecureServing, c.ext.APIServiceInstallOptions
	for _, addr := range []string{net.JoinHostPort(kube.Address, kube.Port), net.JoinHostPort(api.LocalServingHost, strconv.Itoa(api.LocalServingPort))} {
		if conn, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
			_ = conn.Close()
			return true
		}
	}
	return false
}

// principal is the identity of the cell's broker, whose ServiceAccount the
// CellReconciler makes.
func (c *centralPlane) principal(ctx context.Context, cell string) *rest.Config {
	GinkgoHelper()
	accounts := kubernetes.NewForConfigOrDie(c.cfg).CoreV1().ServiceAccounts(computev1alpha1.CellNamespace)
	cfg := rest.AnonymousClientConfig(c.cfg)
	Eventually(func() error {
		tr, err := accounts.CreateToken(ctx, cell, &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](4 * 3600)}}, metav1.CreateOptions{})
		if err == nil {
			cfg.BearerToken = tr.Status.Token
		}
		return err
	}).Should(Succeed())
	return cfg
}

// assignments are m's instances in central.
func (c *centralPlane) assignments(ctx context.Context, g Gomega, m *machine) []runtimev1alpha1.MachineInstance {
	list := &runtimev1alpha1.MachineInstanceList{}
	g.Expect(c.List(ctx, list, client.InNamespace(m.Namespace))).To(Succeed())
	var out []runtimev1alpha1.MachineInstance
	for _, i := range list.Items {
		if i.Spec.MachineRef.UID == m.UID {
			out = append(out, i)
		}
	}
	return out
}

// fences are m's Fences in central.
func (c *centralPlane) fences(ctx context.Context, g Gomega, m *machine) []runtimev1alpha1.Fence {
	list := &runtimev1alpha1.FenceList{}
	g.Expect(c.List(ctx, list, client.InNamespace(m.Namespace))).To(Succeed())
	var out []runtimev1alpha1.Fence
	for _, f := range list.Items {
		if f.Spec.MachineRef.UID == m.UID {
			out = append(out, f)
		}
	}
	return out
}
