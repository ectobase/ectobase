// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprovider_test

import (
	"context"
	"path"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// backends are one spec's pool and network plugin, of names of their own, so
// that no spec sees the grants of another: a fake backend of each, and what
// the libraries called.
type backends struct {
	pool, plugin, class string
	volumes             *fake.VolumeRuntime
	network             *fake.NetworkRuntime
	calls               *recorder
	hooks               *hooks
	// callTimeout is how long the libraries wait for an answer.
	callTimeout time.Duration

	volumeConn, networkConn grpc.ClientConnInterface
	rawVolumes              volumeruntimev1alpha1.VolumeRuntimeClient
	rawNetwork              networkruntimev1alpha1.NetworkRuntimeClient
}

func newBackends() *backends {
	id := short()
	b := &backends{pool: "pool-" + id, plugin: "net-" + id, class: "class-" + id,
		volumes: fake.NewVolumeRuntime(), network: fake.NewNetworkRuntime(), calls: &recorder{}, hooks: &hooks{}, callTimeout: 5 * time.Second}
	b.volumeConn, b.networkConn = fake.Serve(GinkgoT(), b.volumes.Register), fake.Serve(GinkgoT(), b.network.Register)
	b.rawVolumes = volumeruntimev1alpha1.NewVolumeRuntimeClient(b.volumeConn)
	b.rawNetwork = networkruntimev1alpha1.NewNetworkRuntimeClient(b.networkConn)
	return b
}

func (b *backends) volumeEnforcer() string { return runtimev1alpha1.VolumePoolEnforcer(b.pool) }

// link is a site as a provider reaches it.
type link struct {
	*site
	via *testenv.Proxy
}

// cells are how the provider enforcer finds its cells: it knows the sites of links from the
// start, by their way. It has one certificate for all of them, and takes none to another one
// that central knows, which is another spec's.
func cells(enforcer string, links []link) *providercell.Cells {
	GinkgoHelper()
	p := testenv.NewProviderCells(ctx, central, "suite-"+short(), enforcer)
	var known []providercell.Cell
	via := map[string]*testenv.Proxy{}
	for _, l := range links {
		known = append(known, l.known())
		via[l.name] = l.via
	}
	p.Know(ctx, known...)
	return p.Via(func(cell string, cfg *rest.Config) {
		switch way, ours := via[cell]; {
		case !ours:
			cfg.CertFile, cfg.KeyFile = "", ""
		case way != nil:
			cfg.Host = way.Config(cfg).Host
		}
	})
}

// reach is links that nothing is in the way of.
func reach(sites ...*site) []link {
	var out []link
	for _, s := range sites {
		out = append(out, link{site: s})
	}
	return out
}

// centralVia are the configurations of b's two registered provider identities
// at central, over via if not nil.
func (b *backends) centralVia(via *testenv.Proxy) (volumes, network *rest.Config) {
	volumes = testenv.RegisterVolumePool(ctx, central, centralCfg, b.pool, b.pool)
	network = testenv.RegisterNetworkPlugin(ctx, central, centralCfg, b.plugin, b.plugin)
	if via != nil {
		return via.Config(volumes), via.Config(network)
	}
	return volumes, network
}

// start runs both providers of b, for central over via and the sites of links, as one
// replica, until stop or the end of the spec.
func (b *backends) start(via *testenv.Proxy, links ...link) (stop func()) {
	GinkgoHelper()
	volumes, network := b.centralVia(via)
	var ofPool, ofPlugin *providercell.Cells
	if len(links) > 0 {
		ofPool, ofPlugin = cells(b.volumeEnforcer(), links), cells(b.plugin, links)
	}
	vp, err := volumeprovider.New(volumeprovider.Options{Pool: b.pool, Provisioner: b.class + ".storage.ectobase.dev", Capacity: resource.MustParse("100Gi"),
		ReachableFrom: &metav1.LabelSelector{}, Config: volumes, VolumeRuntime: b.calls.over(b.volumeConn), ResyncInterval: time.Second, CallTimeout: b.callTimeout,
		LeaderElectionNamespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Cells: ofPool})
	Expect(err).NotTo(HaveOccurred())
	np, err := networkprovider.New(networkprovider.Options{Plugin: b.plugin, Hooks: b.hooks, Config: network, NetworkRuntime: b.calls.over(b.networkConn),
		ResyncInterval: time.Second, CallTimeout: b.callTimeout, LeaderElectionNamespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Cells: ofPlugin})
	Expect(err).NotTo(HaveOccurred())

	pctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, run := range []func(context.Context) error{vp.Start, np.Start} {
		wg.Go(func() {
			defer GinkgoRecover()
			Expect(run(pctx)).To(Succeed())
		})
	}
	stop = func() {
		cancel()
		wg.Wait()
	}
	DeferCleanup(stop)
	return stop
}

// hooks prepare every grant with the context "ctx:<uid>".
type hooks struct {
	mu       sync.Mutex
	prepared map[string]int
}

func (h *hooks) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return nil, false, nil
}

func (h *hooks) Prepare(_ context.Context, na *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.prepared == nil {
		h.prepared = map[string]int{}
	}
	h.prepared[na.Name]++
	return []byte("ctx:" + string(na.UID)), nil
}

func (h *hooks) Release(context.Context, *runtimev1alpha1.NetworkAttachment) error { return nil }

func (h *hooks) count(name string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.prepared[name]
}

// recorder keeps every request the libraries sent, Identity's left out.
type recorder struct {
	mu   sync.Mutex
	sent []sent
}

type sent struct {
	service, verb string
	req           proto.Message
}

type recording struct {
	grpc.ClientConnInterface
	r *recorder
}

func (r *recorder) over(conn grpc.ClientConnInterface) grpc.ClientConnInterface {
	return recording{conn, r}
}

func (c recording) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if !strings.Contains(method, identityv1alpha1.Identity_ServiceDesc.ServiceName) {
		c.r.mu.Lock()
		c.r.sent = append(c.r.sent, sent{service: path.Base(path.Dir(method)), verb: path.Base(method), req: proto.Clone(args.(proto.Message))})
		c.r.mu.Unlock()
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

const (
	volumeRuntime  = "ectobase.eri.volumeruntime.v1alpha1.VolumeRuntime"
	networkRuntime = "ectobase.eri.networkruntime.v1alpha1.NetworkRuntime"
)

// of are the requests of verb sent to service ("" for any), in order.
func (r *recorder) of(service, verb string) []proto.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []proto.Message
	for _, s := range r.sent {
		if (service == "" || s.service == service) && s.verb == verb {
			out = append(out, s.req)
		}
	}
	return out
}

// quietGrants waits out the initial writes coming back through the watch.
// Several probes must pass without another call for a disk.
func (r *recorder) quietGrants() {
	GinkgoHelper()
	count := func() int {
		return len(r.of(volumeRuntime, "Publish")) + len(r.of(volumeRuntime, "AuthorizeHost"))
	}
	last := count()
	Eventually(func() bool {
		before := last
		last = count()
		return before == last
	}).WithPolling(settle / 8).MustPassRepeatedly(9).Should(BeTrue())
}

// mutating are all requests sent but AssessHosts, and but CreateVolume, which
// is central's for the Volume (cellconn's tests go over every method).
func (r *recorder) mutating() []sent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []sent
	for _, s := range r.sent {
		if s.verb != "AssessHosts" && s.verb != "CreateVolume" {
			out = append(out, s)
		}
	}
	return out
}

// delegationOf is the cell's authority req carries, nil for none.
func delegationOf(req proto.Message) *corev1alpha1.DelegationRef {
	if d, ok := req.(interface {
		GetDelegation() *corev1alpha1.DelegationRef
	}); ok {
		return d.GetDelegation()
	}
	return nil
}

// ends is the delegation req ends, nil for none.
func ends(req proto.Message) *corev1alpha1.EndedDelegation {
	if d, ok := req.(interface {
		GetEndsDelegation() *corev1alpha1.EndedDelegation
	}); ok {
		return d.GetEndsDelegation()
	}
	return nil
}

// replica is another provider process on b's backends.
func (b *backends) replica() *backends {
	r := *b
	r.calls = &recorder{}
	return &r
}
