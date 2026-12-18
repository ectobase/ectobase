// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Cell is ectobase-apiserver --mode=cell on an etcd of its own: no
// kube-apiserver, no kubeconfig, and in-cluster variables that point nowhere
// with no ServiceAccount token.
type Cell struct {
	// CA is the cell's CA: it issued the serving certificate and verifies
	// client certificates.
	CA *CA
	// Host is the cell-apiserver's URL.
	Host string

	dir     string
	args    []string
	session *gexec.Session
}

var cellBinary = sync.OnceValues(func() (string, error) {
	return gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-apiserver")
})

// StartCell starts a cell and registers its shutdown with Ginkgo. Call it
// from BeforeSuite or BeforeAll; call CleanupCellBinaries from AfterSuite.
func StartCell() *Cell {
	dir, err := os.MkdirTemp("", "ectobase-cell-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(os.RemoveAll, dir)

	etcd := &envtest.Etcd{Out: ginkgo.GinkgoWriter, Err: ginkgo.GinkgoWriter}
	gomega.Expect(etcd.Start()).To(gomega.Succeed())
	ginkgo.DeferCleanup(etcd.Stop)

	ca := NewCA("cell-ca")
	crt, key := ca.ServingCert()
	for name, data := range map[string][]byte{"serving.crt": crt, "serving.key": key, "client-ca.crt": ca.PEM} {
		gomega.Expect(os.WriteFile(filepath.Join(dir, name), data, 0o600)).To(gomega.Succeed())
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	port := l.Addr().(*net.TCPAddr).Port
	gomega.Expect(l.Close()).To(gomega.Succeed())

	c := &Cell{CA: ca, Host: fmt.Sprintf("https://127.0.0.1:%d", port), dir: dir, args: []string{
		"--mode=cell",
		"--etcd-servers=" + etcd.URL.String(),
		"--bind-address=127.0.0.1",
		fmt.Sprintf("--secure-port=%d", port),
		"--tls-cert-file=" + filepath.Join(dir, "serving.crt"),
		"--tls-private-key-file=" + filepath.Join(dir, "serving.key"),
		"--client-ca-file=" + filepath.Join(dir, "client-ca.crt"),
	}}
	c.start()
	ginkgo.DeferCleanup(c.stop)
	return c
}

// CleanupCellBinaries removes the apiserver binary StartCell built.
func CleanupCellBinaries() { gexec.CleanupBuildArtifacts() }

func (c *Cell) start() {
	bin, err := cellBinary()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cmd := exec.Command(bin, c.args...)
	cmd.Dir = c.dir // the generic apiserver writes self-signed defaults relative to it before flags are parsed
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + c.dir, "KUBERNETES_SERVICE_HOST=127.0.0.1", "KUBERNETES_SERVICE_PORT=1"}
	c.session, err = gexec.Start(cmd, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Eventually(func() (int, error) { return HTTPStatus(c.AnonymousConfig(), http.MethodGet, "/readyz") }).
		WithTimeout(time.Minute).WithPolling(250 * time.Millisecond).Should(gomega.Equal(http.StatusOK))
}

func (c *Cell) stop() {
	if c.session != nil {
		c.session.Terminate().Wait(30 * time.Second)
	}
}

// Restart stops the cell-apiserver and starts it again on the same etcd and
// port; it returns once /readyz answers 200.
func (c *Cell) Restart() { c.stop(); c.start() }

// Config is a client config with a certificate for user cn in groups,
// issued by the cell's CA.
func (c *Cell) Config(cn string, groups ...string) *rest.Config {
	crt, key := c.CA.ClientCert(cn, groups...)
	return &rest.Config{Host: c.Host, TLSClientConfig: rest.TLSClientConfig{CAData: c.CA.PEM, CertData: crt, KeyData: key}}
}

// AdminConfig is a cell admin's config (CN cell-admin, ectobase:cell-admins).
func (c *Cell) AdminConfig() *rest.Config { return c.Config("cell-admin", "ectobase:cell-admins") }

// AnonymousConfig trusts the cell's CA and presents no certificate.
func (c *Cell) AnonymousConfig() *rest.Config {
	return &rest.Config{Host: c.Host, TLSClientConfig: rest.TLSClientConfig{CAData: c.CA.PEM}}
}

// HTTPStatus does one request with cfg's TLS identity and returns its status.
func HTTPStatus(cfg *rest.Config, method, path string) (int, error) {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(cfg.CAData)
	tc := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if cfg.CertData != nil {
		pair, err := tls.X509KeyPair(cfg.CertData, cfg.KeyData)
		if err != nil {
			return 0, err
		}
		tc.Certificates = []tls.Certificate{pair}
	}
	req, err := http.NewRequest(method, cfg.Host+path, nil)
	if err != nil {
		return 0, err
	}
	resp, err := (&http.Client{Transport: &http.Transport{TLSClientConfig: tc}, Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// CellScheme has the types a cell serves: client-go's (Leases) and runtime.
func CellScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	return s
}
