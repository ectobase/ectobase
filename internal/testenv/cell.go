// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellfaults"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/trust"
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
	// EtcdURL is the URL of the cell's etcd, which its replicas share.
	EtcdURL string

	dir      string
	tlsDir   string   // the mounted Secret with the certificates, which replicas share
	trustDir string   // the mounted ConfigMap with central's CAs, which they share too
	base     []string // the flags every replica of the cell shares
	args     []string // without --secure-port
	port     int
	process  *envtest.Process
	cfg      cellConfig
	// replicas are the other cell-apiservers StartCell started
	// (WithAPIServerReplicas).
	replicas []*Cell
	// trust is the cell agent's copy of central's trust bundle; it stays when a
	// cell agent is started again.
	trust cellTrust
	// pauses numbers the admission pauses armed on this replica (ArmPause).
	pauses atomic.Int64
}

// startAttempts bounds how often a cell is started again after its process
// exited before it was ready, such as when another process took its port
// between choosing it and binding it.
const startAttempts = 5

// apiServer is the ectobase-apiserver every server is a process of; empty,
// it is built from source.
var apiServer string

// UseAPIServer makes Start and StartCell run the ectobase-apiserver at path
// instead of building one, for a program that has no source tree. The faults
// build still needs the source. Call it before them.
func UseAPIServer(path string) { apiServer = path }

// apiServerBinary is the ectobase-apiserver of the central and the cells of a
// suite, built once.
func apiServerBinary() (string, error) {
	if apiServer != "" {
		return apiServer, nil
	}
	return builtBinary()
}

var builtBinary = sync.OnceValues(func() (string, error) {
	return gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-apiserver")
})

// CellOption configures StartCell.
type CellOption func(*cellConfig)

type cellConfig struct {
	args      []string
	env       []string
	faults    bool
	waitReady bool
	// bare: no CellConfiguration is created (WithoutCellConfiguration).
	bare bool
	// notJoined: the cell has no providers' CA yet (NotJoined).
	notJoined bool
	// replicas is how many cell-apiservers StartCell starts on the etcd
	// (WithAPIServerReplicas); 0 means 1.
	replicas int
	opts     []CellOption
	// etcd is another address of the etcd (WithEtcd).
	etcd string
}

// WithArgs adds apiserver flags after the defaults: a later value of a
// flag wins over an earlier one (a list flag accumulates).
func WithArgs(args ...string) CellOption {
	return func(c *cellConfig) { c.args = append(c.args, args...) }
}

// WithFaults starts the cellfaults build with env (KEY=VALUE) set; see
// internal/apiservercmd/faults.go.
func WithFaults(env ...string) CellOption {
	return func(c *cellConfig) { c.faults, c.env = true, append(c.env, env...) }
}

// WithEtcd has a replica (StartReplica) reach the etcd at url: over a Proxy.
func WithEtcd(url string) CellOption { return func(c *cellConfig) { c.etcd = url } }

// NotWaitingForReady makes StartCell return once /livez answers, so a spec
// sees /readyz before it is 200.
func NotWaitingForReady() CellOption { return func(c *cellConfig) { c.waitReady = false } }

// WithoutCellConfiguration makes StartCell create no CellConfiguration, so
// a spec sees the cell before its installer configured it.
func WithoutCellConfiguration() CellOption { return func(c *cellConfig) { c.bare = true } }

// NotJoined starts the cell before it has the providers' CA from central
// (WriteProviderCA).
func NotJoined() CellOption { return func(c *cellConfig) { c.notJoined = true } }

var faultsBinary = sync.OnceValues(func() (string, error) {
	return gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-apiserver", "-tags=cellfaults")
})

// StartCell starts a cell and registers its shutdown with Ginkgo. Unless
// WithoutCellConfiguration, it creates the cell's CellConfiguration
// (DefaultCellConfiguration) as the cell admin, as an installer does. Call it
// from BeforeSuite or BeforeAll; call CleanupCellBinaries from AfterSuite.
func StartCell(opts ...CellOption) *Cell {
	cfg := cellConfig{waitReady: true}
	for _, o := range opts {
		o(&cfg)
	}
	cfg.opts = opts

	dir, err := os.MkdirTemp("", "ectobase-cell-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(os.RemoveAll, dir)

	data := filepath.Join(dir, "etcd")
	gomega.Expect(os.Mkdir(data, 0o700)).To(gomega.Succeed())
	etcd, err := envtest.StartEtcd(data, ginkgo.GinkgoWriter)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(etcd.Stop)

	ca := NewCA("cell-ca")
	crt, key := ca.ServingCert()
	tlsDir := filepath.Join(dir, "tls")
	WriteSecret(tlsDir, map[string][]byte{"tls.crt": crt, "tls.key": key, "ca.crt": ca.PEM})
	trustDir := filepath.Join(dir, "trust")
	if !cfg.notJoined {
		WriteSecret(trustDir, map[string][]byte{trust.KeyProviderCA: ProviderCA().PEM})
	}

	c := &Cell{CA: ca, dir: dir, tlsDir: tlsDir, trustDir: trustDir, EtcdURL: etcd.URL, base: []string{
		"--mode=cell",
		"--etcd-servers=" + etcd.URL,
		"--bind-address=127.0.0.1",
		"--tls-cert-file=" + filepath.Join(tlsDir, "tls.crt"),
		"--tls-private-key-file=" + filepath.Join(tlsDir, "tls.key"),
		"--client-ca-file=" + filepath.Join(tlsDir, "ca.crt"),
		"--provider-client-ca-file=" + filepath.Join(trustDir, trust.KeyProviderCA),
		// The cell suites' computelets renew 4–8 s Leases and set zone.
		"--host-label-keys=zone",
		"--host-lease-duration-min=1s",
		"--host-lease-duration-max=1m",
	}, cfg: cfg}
	c.args = append(slices.Clone(c.base), cfg.args...)
	c.launch()
	register(c)
	for range cfg.replicas - 1 {
		c.replicas = append(c.replicas, c.StartReplica(opts...))
	}
	if !cfg.bare {
		// The installer's step (cell-controllers plan B D-B4), as the cell
		// admin; retried while the cell is not ready yet.
		cl, err := client.New(c.AdminConfig(), client.Options{Scheme: CellScheme()})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Eventually(func(ctx context.Context) error {
			return client.IgnoreAlreadyExists(cl.Create(ctx, &runtimev1alpha1.CellConfiguration{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellConfigurationName}, Spec: DefaultCellConfiguration()}))
		}).WithContext(context.Background()).WithTimeout(time.Minute).Should(gomega.Succeed())
	}
	return c
}

// StartReplica starts another cell-apiserver of c: the same etcd, CA and
// serving certificate, on a port of its own, with opts (its own flags and
// faults). It registers its shutdown with Ginkgo.
func (c *Cell) StartReplica(opts ...CellOption) *Cell {
	cfg := cellConfig{waitReady: true}
	for _, o := range opts {
		o(&cfg)
	}
	base := slices.Clone(c.base)
	if cfg.etcd != "" {
		base[slices.Index(base, "--etcd-servers="+c.EtcdURL)] = "--etcd-servers=" + cfg.etcd
	}
	dir, err := os.MkdirTemp(c.dir, "replica-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	r := &Cell{CA: c.CA, dir: dir, tlsDir: c.tlsDir, trustDir: c.trustDir, EtcdURL: c.EtcdURL, base: base, args: append(slices.Clone(base), cfg.args...), cfg: cfg}
	r.launch()
	register(r)
	return r
}

// launch starts c on a free port and registers its shutdown.
func (c *Cell) launch() {
	ginkgo.DeferCleanup(c.stop)
	// The server binds the port itself, so a free port is only free when it
	// is chosen: a cell that exits before it is ready gets a new one.
	for range startAttempts {
		c.port = freePort()
		c.Host = fmt.Sprintf("https://127.0.0.1:%d", c.port)
		if c.start() {
			return
		}
	}
	ginkgo.Fail(fmt.Sprintf("the cell-apiserver exited before it was ready, %d times", startAttempts))
}

// CleanupCellBinaries removes the apiserver binaries that were built.
func CleanupCellBinaries() { gexec.CleanupBuildArtifacts() }

func freePort() int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { gomega.Expect(l.Close()).To(gomega.Succeed()) }()
	return l.Addr().(*net.TCPAddr).Port
}

// start runs the cell-apiserver on c.port and waits until /readyz (with
// NotWaitingForReady: /livez) answers
// 200 (true) or the process exits (false).
func (c *Cell) start() bool {
	binary := apiServerBinary
	if c.cfg.faults {
		binary = faultsBinary
	}
	bin, err := binary()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cmd := exec.Command(bin, append(c.args, fmt.Sprintf("--secure-port=%d", c.port))...)
	cmd.Dir = c.dir // the generic apiserver writes self-signed defaults relative to it before flags are parsed
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + c.dir, "KUBERNETES_SERVICE_HOST=127.0.0.1", "KUBERNETES_SERVICE_PORT=1"}, c.cfg.env...)
	if c.cfg.faults {
		// The admission pause hook's markers and armed rules (ArmPause).
		cmd.Env = append(cmd.Env, cellfaults.EnvFaultsDir+"="+c.dir)
	}
	probe := "/readyz"
	if !c.cfg.waitReady {
		probe = "/livez"
	}
	c.process, err = envtest.StartProcess(cmd, ginkgo.GinkgoWriter)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	var ready bool
	gomega.Eventually(func() bool {
		select {
		case <-c.process.Exited():
			return true
		default:
		}
		code, err := HTTPStatus(c.AnonymousConfig(), http.MethodGet, probe)
		ready = err == nil && code == http.StatusOK
		return ready
	}).WithTimeout(time.Minute).WithPolling(250*time.Millisecond).Should(gomega.BeTrue(), "the cell-apiserver did not become ready")
	return ready
}

// stop terminates the cell-apiserver and kills it if it has not exited 10 s
// later: a graceful shutdown waits up to a minute for open watch
// connections, as a pod's does until its kill.
func (c *Cell) stop() {
	if c.process != nil {
		_ = c.process.Stop(10 * time.Second) // the error says that it was killed
	}
}

// Restart stops the cell-apiserver and starts it again on the same etcd and
// port; it returns once /readyz answers 200.
func (c *Cell) Restart() {
	c.stop()
	c.startAgain()
}

// startAgain starts the stopped cell-apiserver on its port again; it
// returns once /readyz answers 200.
func (c *Cell) startAgain() {
	for range startAttempts {
		if c.start() {
			return
		}
		time.Sleep(time.Second) // the port is still held
	}
	ginkgo.Fail(fmt.Sprintf("the cell-apiserver did not restart on port %d", c.port))
}

// WriteClientCA replaces the cell-apiserver's --client-ca-file with bundle;
// the server picks it up without a restart.
func (c *Cell) WriteClientCA(bundle []byte) {
	WriteSecret(c.tlsDir, map[string][]byte{"ca.crt": bundle})
}

// WriteProviderCA gives the cell the providers' CA, as its agent does once the
// cell has joined central; the server picks it up without a restart.
func (c *Cell) WriteProviderCA(bundle []byte) {
	WriteSecret(c.trustDir, map[string][]byte{trust.KeyProviderCA: bundle})
}

// WriteServingCert replaces the cell-apiserver's serving certificate and its
// key; the server picks them up without a restart.
func (c *Cell) WriteServingCert(crt, key []byte) {
	WriteSecret(c.tlsDir, map[string][]byte{"tls.crt": crt, "tls.key": key})
}

// WriteSecret sets files in dir, and keeps the others, as the kubelet updates a
// mounted Secret: each file is a link into the directory that the link ..data
// names, so all change at once when that link does, and no file is ever written
// again. What watches a file sees it go.
func WriteSecret(dir string, files map[string][]byte) {
	data := filepath.Join(dir, "..data")
	gomega.Expect(os.MkdirAll(dir, 0o700)).To(gomega.Succeed())
	next, err := os.MkdirTemp(dir, "..version-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	last, err := os.Readlink(data)
	if err == nil {
		gomega.Expect(os.CopyFS(next, os.DirFS(data))).To(gomega.Succeed())
	} else {
		gomega.Expect(err).To(gomega.MatchError(os.ErrNotExist))
	}
	for name, content := range files {
		gomega.Expect(os.WriteFile(filepath.Join(next, name), content, 0o600)).To(gomega.Succeed())
	}
	gomega.Expect(os.Symlink(filepath.Base(next), data+"_tmp")).To(gomega.Succeed())
	gomega.Expect(os.Rename(data+"_tmp", data)).To(gomega.Succeed())
	for name := range files {
		if err := os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)); err != nil {
			gomega.Expect(err).To(gomega.MatchError(os.ErrExist))
		}
	}
	if last != "" {
		gomega.Expect(os.RemoveAll(filepath.Join(dir, last))).To(gomega.Succeed())
	}
}

// Config is a client config with a certificate for user cn in groups,
// issued by the cell's CA.
func (c *Cell) Config(cn string, groups ...string) *rest.Config {
	return c.ConfigOf(c.CA, cn, groups...)
}

// ConfigOf is Config with a certificate that ca issued.
func (c *Cell) ConfigOf(ca *CA, cn string, groups ...string) *rest.Config {
	crt, key := ca.ClientCert(cn, groups...)
	return &rest.Config{Host: c.Host, TLSClientConfig: rest.TLSClientConfig{CAData: c.CA.PEM, CertData: crt, KeyData: key}}
}

// AdminConfig is a cell admin's config (CN cell-admin, ectobase:cell-admins).
func (c *Cell) AdminConfig() *rest.Config { return c.Config("cell-admin", "ectobase:cell-admins") }

// AnonymousConfig trusts the cell's CA and presents no certificate.
func (c *Cell) AnonymousConfig() *rest.Config {
	return &rest.Config{Host: c.Host, TLSClientConfig: rest.TLSClientConfig{CAData: c.CA.PEM}}
}

// transports are HTTPStatus's transports, one per TLS identity.
var transports sync.Map // string(CA + CertData) -> *http.Transport

func transportFor(cfg *rest.Config) (*http.Transport, error) {
	ca := cfg.CAData
	if cfg.CAFile != "" {
		var err error
		if ca, err = os.ReadFile(cfg.CAFile); err != nil {
			return nil, err
		}
	}
	k := string(ca) + "\x00" + string(cfg.CertData)
	if t, ok := transports.Load(k); ok {
		return t.(*http.Transport), nil
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	tc := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if cfg.CertData != nil {
		pair, err := tls.X509KeyPair(cfg.CertData, cfg.KeyData)
		if err != nil {
			return nil, err
		}
		tc.Certificates = []tls.Certificate{pair}
	}
	t, _ := transports.LoadOrStore(k, &http.Transport{TLSClientConfig: tc})
	return t.(*http.Transport), nil
}

// HTTPStatus does one request with cfg's TLS identity and returns its status.
func HTTPStatus(cfg *rest.Config, method, path string) (int, error) {
	code, _, err := HTTPDo(cfg, method, path)
	return code, err
}

// HTTPDo does one request with cfg's TLS identity and returns its status and
// body.
func HTTPDo(cfg *rest.Config, method, path string) (int, string, error) {
	return HTTPSend(cfg, method, path, "", nil)
}

// HTTPSend does one request with cfg's TLS identity, sending payload as
// contentType ("" and nil: none), exactly as given: the raw client of the
// contended specs (design §7, Mechanisms: a host's certificate sending a
// status write with a chosen inventory). It returns the status and body.
func HTTPSend(cfg *rest.Config, method, path, contentType string, payload []byte) (int, string, error) {
	var rt http.RoundTripper
	if cfg.WrapTransport != nil || cfg.Impersonate.UserName != "" {
		// A config with request headers (a central replica's
		// Replica.Config: the front-proxy certificate and X-Remote-*; a
		// cell's, which is impersonated) goes
		// through client-go's transport, built per request.
		c, err := rest.HTTPClientFor(cfg)
		if err != nil {
			return 0, "", err
		}
		defer c.CloseIdleConnections()
		rt = c.Transport
	} else {
		t, err := transportFor(cfg)
		if err != nil {
			return 0, "", err
		}
		// No connection outlives the request: a connection keeps the client
		// certificate it was opened with, or none if the server did not ask for
		// its CA then, and a stopped server leaves it dead.
		defer t.CloseIdleConnections()
		rt = t
	}
	var in io.Reader
	if payload != nil {
		in = bytes.NewReader(payload)
	}
	req, err := http.NewRequest(method, cfg.Host+path, in)
	if err != nil {
		return 0, "", err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := (&http.Client{Transport: rt, Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

// CellScheme has the types a cell serves: client-go's (Leases) and runtime.
func CellScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	return s
}

// CellAgentConfig is the cell agent's identity: ectobase:cell-agent, CN = O
// (cell-controllers spec §5.2). It has the cell's CAs from the file that WriteClientCA
// writes, and tells central of them.
func (c *Cell) CellAgentConfig() *rest.Config {
	cfg := c.Config(policy.GroupCellAgent, policy.GroupCellAgent)
	cfg.CAData, cfg.CAFile = nil, filepath.Join(c.tlsDir, "ca.crt")
	return cfg
}

// SchedulerConfig is the cell scheduler's identity: ectobase:cell-scheduler.
func (c *Cell) SchedulerConfig() *rest.Config {
	return c.Config(policy.GroupCellScheduler, policy.GroupCellScheduler)
}

// ControllerManagerConfig is the cell controller manager's identity:
// ectobase:cell-controller-manager.
func (c *Cell) ControllerManagerConfig() *rest.Config {
	return c.Config(policy.GroupCellControllerManager, policy.GroupCellControllerManager)
}

// ProviderConfig is the identity of the provider enforcer (volumepool/<pool>
// or a network plugin's name): system:provider:<enforcer> in
// ectobase:cell-providers.
func (c *Cell) ProviderConfig(enforcer string) *rest.Config {
	return c.ConfigOf(ProviderCA(), policy.ProviderPrefix+enforcer, policy.GroupCellProviders)
}

// HostConfig is host's computelet identity: system:hypervisor:<host> in
// ectobase:hypervisors, its certificate naming the storage addresses the
// host may report (cell-apiserver spec §4.2).
func (c *Cell) HostConfig(host string, storage ...net.IP) *rest.Config {
	crt, key := must2(c.CA.Hypervisor(host, storage...))
	return &rest.Config{Host: c.Host, TLSClientConfig: rest.TLSClientConfig{CAData: c.CA.PEM, CertData: crt, KeyData: key}}
}

// StartCellClient starts a cell (StartCell) and returns a cell-admin client
// with scheme, for a suite's fixtures and assertions, and the cell: its
// CellAgentConfig and HostConfig are the identities of the cell agent and
// computelets the suite runs. Register CleanupCellBinaries in the suite's
// AfterSuite.
func StartCellClient(scheme *runtime.Scheme, opts ...CellOption) (client.Client, *Cell) {
	c := StartCell(opts...)
	cl, err := client.New(c.AdminConfig(), client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return cl, c
}

// Metrics returns the cell-apiserver's /metrics, read as a cell admin.
func (c *Cell) Metrics() string {
	cfg := c.AdminConfig()
	t, err := transportFor(cfg)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	resp, err := (&http.Client{Transport: t, Timeout: 30 * time.Second}).Get(c.Host + "/metrics")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(resp.StatusCode).To(gomega.Equal(http.StatusOK), string(b))
	return string(b)
}

// DefaultCellConfiguration is the configuration StartCell creates: a 2m host grace
// period, 2s clock skew and a 10s activation margin (cell-controllers spec §5.5).
func DefaultCellConfiguration() runtimev1alpha1.CellConfigurationSpec {
	return runtimev1alpha1.CellConfigurationSpec{
		HostGracePeriod: metav1.Duration{Duration: 2 * time.Minute},
		MaxClockSkew:    metav1.Duration{Duration: 2 * time.Second},
	}
}

// SetCellConfiguration sets the cell's CellConfiguration to spec through c
// (a cell admin's client), creating it if there is none: a suite tunes the
// host grace period this way.
func SetCellConfiguration(ctx context.Context, c client.Client, spec runtimev1alpha1.CellConfigurationSpec) {
	gomega.Eventually(func(ctx context.Context) error {
		cc := &runtimev1alpha1.CellConfiguration{}
		err := c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cc)
		if apierrors.IsNotFound(err) {
			cc = &runtimev1alpha1.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellConfigurationName}, Spec: spec}
			return c.Create(ctx, cc)
		}
		if err != nil {
			return err
		}
		cc.Spec = spec
		return c.Update(ctx, cc)
	}).WithContext(ctx).WithTimeout(time.Minute).Should(gomega.Succeed())
}
