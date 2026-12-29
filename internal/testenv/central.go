// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"net"
	"net/url"
	"time"

	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	"github.com/ectobase/ectobase/config/apiservice"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// Central is central for a suite: an etcd, a kube-apiserver and the
// ectobase-apiserver that it aggregates. Its API servers can be stopped and
// started again.
type Central struct {
	Client client.Client
	Config *rest.Config
	// Clients is the CA of its clients, for a signer.
	Clients *ClientCA

	env *envtest.Environment
}

// central is the one that StartCentral started last.
var central *Central

// CentralOption configures Start and StartCentral.
type CentralOption func(*envtest.Options)

// WithCentralFaults runs central (and the replicas CentralReplica starts) as
// the cellfaults build, whose fault hooks a replica takes from its environment
// (ECTOBASE_CENTRAL_*). Without fault variables it behaves as the production
// build.
func WithCentralFaults() CentralOption {
	return func(o *envtest.Options) { o.Program = faultsBinary }
}

// Start is StartCentral for a suite that needs no more than its API.
func Start(scheme *runtime.Scheme, opts ...CentralOption) (client.Client, *rest.Config) {
	c := StartCentral(scheme, opts...)
	return c.Client, c.Config
}

// StartCentral starts central, waits until its API groups are served, and
// registers its shutdown with Ginkgo. A suite calls it once, in its
// BeforeSuite: the cleanup removes the programs that were built, those of the
// cells too.
func StartCentral(scheme *runtime.Scheme, opts ...CentralOption) *Central {
	o := envtest.Options{
		Program:     apiServerBinary,
		Args:        []string{"--mode=central", "--console-client-secret=" + consoleSecret},
		APIServices: apiservice.FS,
		// For the tokens that cells join with.
		KubeAPIServerArgs: []string{"--enable-bootstrap-token-auth=true"},
		Out:               ginkgo.GinkgoWriter,
	}
	for _, opt := range opts {
		opt(&o)
	}
	if apiServer == "" {
		ginkgo.DeferCleanup(gexec.CleanupBuildArtifacts)
	}
	env, err := envtest.Start(o)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(env.Stop)
	c := &Central{Config: env.Config, Clients: readClientCA(env.ClientCAFile, env.ClientCAKeyFile), env: env}
	c.Client, err = client.New(c.Config, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	central = c
	return c
}

// Stop stops both API servers, and the replicas. etcd runs on, and with it
// everything that central stored.
func (c *Central) Stop() { gomega.Expect(c.env.StopServers()).To(gomega.Succeed()) }

// Restart starts what Stop stopped, but no replicas, with the same addresses,
// certificates and tokens, and waits until central's API is served.
func (c *Central) Restart() { gomega.Expect(c.env.StartServers()).To(gomega.Succeed()) }

// Up reports whether one of central's API servers takes connections.
func (c *Central) Up() bool {
	for _, s := range []*envtest.Server{c.env.KubeAPIServer, c.env.Server} {
		u, err := url.Parse(s.URL)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		if conn, err := net.DialTimeout("tcp", u.Host, time.Second); err == nil {
			_ = conn.Close()
			return true
		}
	}
	return false
}

// EtcdURL is the URL of the etcd that central and its replicas share.
func (c *Central) EtcdURL() string { return c.env.EtcdURL }

// CentralEtcdURL is EtcdURL of the central started last.
func CentralEtcdURL() string { return started().EtcdURL() }

// CentralReplica starts another process of the central apiserver Start
// booted, on the same etcd, with env (KEY=value) added to its environment,
// and stops it when the spec or suite ends. It is reached directly, as
// kube-apiserver's aggregator reaches it (Server.Config).
func CentralReplica(env ...string) *envtest.Server {
	r, err := started().env.StartReplica(env...)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(r.Stop)
	return r
}

// CentralConfig returns the config of the central apiserver Start booted,
// for specs that run managers of their own.
func CentralConfig() *rest.Config { return rest.CopyConfig(started().Config) }

func started() *Central {
	gomega.Expect(central).NotTo(gomega.BeNil(), "testenv.Start has not run")
	return central
}

// CentralReplicaOn is CentralReplica with its etcd at another address: that of a
// Proxy.
func CentralReplicaOn(etcd string) *envtest.Server {
	env := started().env
	own := env.EtcdURL
	env.EtcdURL = etcd
	defer func() { env.EtcdURL = own }()
	return CentralReplica()
}

// WithoutAPI restarts central without its ectobase-apiserver: the kube-apiserver has never
// seen that one, as at an installation. StartAPI brings it.
func (c *Central) WithoutAPI() {
	c.Stop()
	gomega.Expect(c.env.KubeAPIServer.Start()).To(gomega.Succeed())
}

// StartAPI starts the ectobase-apiserver. It takes a moment until central serves its API.
func (c *Central) StartAPI() { gomega.Expect(c.env.Server.Start()).To(gomega.Succeed()) }
