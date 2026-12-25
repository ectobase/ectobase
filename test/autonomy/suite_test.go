// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package autonomy_test runs central, one cell and both provider libraries for
// real and shows that the cell goes on recovering its delegated Machines while
// central is stopped (M5, cell autonomy):
//   - central: a kube-apiserver, the ectobase-apiserver and
//     ectobase-controller-manager, each a process of its own
//   - the cell: an ectobase-apiserver process, and in this test process its
//     broker, scheduler and controller manager and a computelet per host
//   - the volume and the network provider library, which serve central and the
//     cell
//
// Only what is outside of core is a fake: the storage backend, the network
// backend, and what each host has of them and its VM runtime. So nothing here
// is shown of Ceph or evpn.
//
// What the specs show is who gets access at the two backends, and that it is
// one execution at a time (monitor). They do not show that only one VM runs: a
// lost host may still run its old one, and most specs say that it does.
//
// The suite is not part of test/centralcell because that one needs its central
// running, and has it from testenv.Start, whose kube-apiserver cannot be
// stopped and started again.
package autonomy_test

import (
	"context"
	"fmt"
	"net/netip"
	"path"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Timings, short so that a host is given up in seconds. They are configuration
// everywhere.
const (
	hostLease    = 6 * time.Second
	hostGrace    = 2 * time.Second
	cellLease    = 12 * time.Second
	cellGrace    = 4 * time.Second
	maxClockSkew = 500 * time.Millisecond

	// recoveryTimeout bounds a recovery on a busy machine.
	recoveryTimeout = 90 * time.Second
)

const (
	ns          = "tenant"
	cellName    = "cell-a"
	hostRange   = "10.60.0.0/24"
	pool        = "pool-a"
	plugin      = "fabric"
	provisioner = "fake.storage.ectobase.dev"
	// The classes of the specs' Machines. One Machine fills a host, so a lost
	// host is the matter of one Machine.
	delegatedClass, plainClass = "delegated", "plain"
	hostCount                  = 8
)

var (
	central *centralPlane
	cell    *testenv.Cell
	cellUID string
	// admin is a cell admin's client of the cell.
	admin client.Client

	volumes *fake.VolumeRuntime
	// signing is the CA that the hosts' statements to the storage backend are signed by.
	signing = fake.NewCellCAs()
	network *fake.NetworkRuntime
	// calls are what both provider libraries asked of the backends.
	calls      = &recorder{}
	rawVolumes volumeruntimev1alpha1.VolumeRuntimeClient
	rawNetwork networkruntimev1alpha1.NetworkRuntimeClient
	// storageProvider and networkProvider run the two libraries.
	storageProvider, networkProvider *provider

	hosts []*host
	watch *monitor
)

func TestAutonomy(t *testing.T) {
	SetDefaultEventuallyTimeout(40 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "cell autonomy suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

// Whatever a spec is about, no rule of the monitor's was broken during it.
var _ = AfterEach(func() { Expect(watch.violations()).To(BeEmpty()) })

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	By("starting central")
	central = startCentral()
	testenv.CellClusterRole(ctx, central)
	testenv.CreateCellNamespaces(ctx, central, testenv.CellClusterRoleName)
	Expect(central.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})).To(Succeed())
	storageIdentity := testenv.RegisterVolumePool(ctx, central, central.cfg, pool, pool)
	networkIdentity := testenv.RegisterNetworkPlugin(ctx, central, central.cfg, plugin, plugin)
	testenv.CreateNetworkClass(ctx, central, plugin, plugin, networkingv1alpha1.HostFencingRequired)
	Expect(central.Create(ctx, &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: pool},
		Spec: storagev1alpha1.VolumeClassSpec{Provisioner: provisioner}})).To(Succeed())
	for name, delegated := range map[string]bool{delegatedClass: true, plainClass: false} {
		Expect(central.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{Resources: hostResources(),
				Recovery: &computev1alpha1.MachineClassRecovery{Delegated: delegated}}})).To(Succeed())
	}
	central.startControllers()
	cellUID = string(testenv.CreateCell(ctx, central, cellName, nil, hostRange).UID)

	By("starting the cell")
	admin, cell = testenv.StartCellClient(testenv.CellScheme())
	config := testenv.DefaultCellConfiguration()
	config.HostGracePeriod.Duration, config.MaxClockSkew.Duration = hostGrace, maxClockSkew
	testenv.SetCellConfiguration(ctx, admin, config)

	By("starting the backends, and both provider libraries on them")
	volumes, network = fake.NewVolumeRuntime(), fake.NewNetworkRuntime()
	// A disk that a host may still write to is let go of on the word of that host, or cut off.
	volumes.NeedStatements(signing.Roots)
	watch = newMonitor(central.up)
	watch.watch(cell, volumes, network)
	volumeConn, networkConn := fake.Serve(GinkgoT(), volumes.Register), fake.Serve(GinkgoT(), network.Register)
	rawVolumes, rawNetwork = volumeruntimev1alpha1.NewVolumeRuntimeClient(volumeConn), networkruntimev1alpha1.NewNetworkRuntimeClient(networkConn)
	served := func(enforcer string) []providercell.Cell {
		return []providercell.Cell{{Name: cellName, UID: types.UID(cellUID), Config: cell.ProviderConfig(enforcer), HostRanges: []netip.Prefix{netip.MustParsePrefix(hostRange)}}}
	}
	storageProvider = &provider{make: func() (func(context.Context) error, error) {
		p, err := volumeprovider.New(volumeprovider.Options{Pool: pool, Provisioner: provisioner, Capacity: resource.MustParse("1Ti"), Config: storageIdentity,
			VolumeRuntime: calls.over(volumeConn), ResyncInterval: time.Second, CallTimeout: 5 * time.Second,
			LeaderElectionNamespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Cells: served(runtimev1alpha1.VolumePoolEnforcer(pool))})
		return p.Start, err
	}}
	networkProvider = &provider{make: func() (func(context.Context) error, error) {
		p, err := networkprovider.New(networkprovider.Options{Plugin: plugin, Hooks: hooks{}, Config: networkIdentity,
			NetworkRuntime: calls.over(networkConn), ResyncInterval: time.Second, CallTimeout: 5 * time.Second,
			LeaderElectionNamespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Cells: served(plugin)})
		return p.Start, err
	}}
	for _, p := range []*provider{storageProvider, networkProvider} {
		p.start()
		DeferCleanup(p.stop)
	}

	By("starting the cell's broker, scheduler and controller manager, and its hosts")
	DeferCleanup(testenv.StartBroker(cell, testenv.Scheme(), broker.Config{Cell: cellName, CentralConfig: central.principal(ctx, cellName),
		HeartbeatDuration: cellLease, Health: broker.Cadence{Interval: 2 * time.Second}}))
	DeferCleanup(testenv.StartCellControllers(cell, testenv.CellScheme()))
	for i := range hostCount {
		h := newHost(fmt.Sprintf("host-%d", i+1), fmt.Sprintf("10.60.0.%d", i+1))
		h.start()
		DeferCleanup(func() { h.lose() })
		hosts = append(hosts, h)
	}
	expectConnected(ctx)
})

func hostResources() corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}
}

// expectConnected waits until central places on the cell: it hears from it.
func expectConnected(ctx context.Context) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		cc := &computev1alpha1.ComputeCell{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: cellName}, cc)).To(Succeed())
		for _, t := range testenv.PlaceableConditions {
			g.Expect(meta.IsStatusConditionTrue(cc.Status.Conditions, t)).To(BeTrue(), "%s: %v", t, meta.FindStatusCondition(cc.Status.Conditions, t))
		}
	}).WithTimeout(recoveryTimeout).Should(Succeed())
}

// provider is the process of one provider library.
type provider struct {
	make   func() (start func(context.Context) error, err error)
	cancel context.CancelFunc
	done   chan struct{}
}

// start runs the library anew, unless it runs.
func (p *provider) start() {
	GinkgoHelper()
	if p.cancel != nil {
		return
	}
	run, err := p.make()
	Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	p.cancel, p.done = cancel, done
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(run(ctx)).To(Succeed())
	}()
}

func (p *provider) stop() {
	if p.cancel != nil {
		p.cancel()
		<-p.done
		p.cancel = nil
	}
}

// hooks are those of a network plugin that needs no context of its own.
type hooks struct{}

func (hooks) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return nil, false, nil
}

func (hooks) Prepare(_ context.Context, na *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	return []byte("network of " + string(na.UID)), nil
}

func (hooks) Release(context.Context, *runtimev1alpha1.NetworkAttachment) error { return nil }

// recorder keeps the calls that changed, or were to change, a backend, with
// their answers.
type recorder struct {
	mu  sync.Mutex
	all []backendCall
	// lost are the calls whose backend answers that it did them, and did not.
	lost func(proto.Message) bool
}

// lose makes the backends answer the calls that match is as done without doing
// them, until the function it returns is called.
func (r *recorder) lose(is func(proto.Message) bool) (stop func()) {
	set := func(is func(proto.Message) bool) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.lost = is
	}
	set(is)
	return func() { set(nil) }
}

func (r *recorder) loses(req proto.Message) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lost != nil && r.lost(req)
}

type backendCall struct {
	verb string
	req  proto.Message
	err  error
}

type recording struct {
	grpc.ClientConnInterface
	r *recorder
}

func (r *recorder) over(conn grpc.ClientConnInterface) grpc.ClientConnInterface {
	return recording{conn, r}
}

func (c recording) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	var err error
	if !c.r.loses(args.(proto.Message)) {
		err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	}
	c.r.mu.Lock()
	defer c.r.mu.Unlock()
	c.r.all = append(c.r.all, backendCall{verb: path.Base(method), req: proto.Clone(args.(proto.Message)), err: err})
	return err
}

// of are the calls of verb whose request is like is, in order.
func of[T proto.Message](r *recorder, verb string, is func(T) bool) []backendCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []backendCall
	for _, c := range r.all {
		if req, ok := c.req.(T); ok && c.verb == verb && is(req) {
			out = append(out, c)
		}
	}
	return out
}
