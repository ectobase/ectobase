// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package envtest_test runs the whole of core against fake ERI hosts:
//   - central runs the instance controller, the scheduler, the lifecycle
//     controllers (migration included), a networkprovider of the plugin evpn on
//     a fake NetworkRuntime, the volume scheduler and a volumeprovider on a
//     fake VolumeRuntime whose class allows live migration
//   - the pool's cell runs the broker, with the host scheduler, the capacity
//     reporter, the hostwatch and the pool Lease renewer, and two computelets on
//     fake hosts
//
// The pool loss spec starts a second cell of its own. The network-plugins
// spec runs its first slice on a cell of its own, pool-slice: three hosts
// with the fake plugins evpn.test and routed.test, and a networkprovider per
// plugin.
package envtest_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const goldenPool = "pool-a"

// Recovery timings, short so the recovery specs run in seconds: a host is
// Lost hostGrace after its Lease (hostLease long) expired, a pool poolGrace
// after its Lease (poolLease long) did. A host declared Lost binds nothing
// for lostHostQuarantine after, even once it is back in service.
const (
	hostLease          = 8 * time.Second
	hostGrace          = 2 * time.Second
	poolLease          = 6 * time.Second
	poolGrace          = 4 * time.Second
	lostHostQuarantine = 5 * time.Second
	// terminatedGrace is how long a machine stays TERMINATED before its
	// computelet asks central to recover it.
	terminatedGrace = 2 * time.Second
)

// Migration timings: a live target may take prepareTimeout to report its
// endpoint (a delivery, a binding and a boot on a fake host), a live attempt
// liveTimeout, and an offline source offlineStopTimeout to stop; a
// rolled-back attempt is retried retryDelay later while its trigger persists.
const (
	prepareTimeout     = 20 * time.Second
	liveTimeout        = 90 * time.Second
	offlineStopTimeout = 10 * time.Second
	retryDelay         = 3 * time.Second
)

// fakeHost is one fake ERI host and the computelet that runs it.
type fakeHost struct {
	name, pool string
	machines   machinev1alpha1.MachineRuntimeClient
	network    *fake.NetworkPlugin
	// rt is the host's fake MachineRuntime: specs set its migration hook and
	// group while it serves.
	rt *fake.MachineRuntime
	// volumePlugin, when set by withVolumePlugin, is the host's fake VolumePlugin,
	// which volumePluginConn reaches: its computelet stages every volume on it.
	// stagings records which volume each attachment id was staged for.
	volumePlugin     *fake.VolumePlugin
	volumePluginConn grpc.ClientConnInterface
	stagings         *stagings

	// storageAddresses are the host's storage-network addresses, unique to
	// it, which its computelet reports on its Host: a lost host is fenced at them.
	storageAddresses []string

	machineConn, networkConn grpc.ClientConnInterface
	// client is a cell admin's client of the host's cell, for the specs;
	// the computelet runs with the host's own certificate of cell.
	client client.Client
	cell   *testenv.Cell
	// stop stops the host's computelet; start runs a new one.
	stop func()
}

var (
	central, pool client.Client
	centralCfg    *rest.Config
	// poolCell is the golden pool's cell.
	poolCell *testenv.Cell
	scheme   *runtime.Scheme
	hosts    []*fakeHost
	storage  *teststorage.Storage
	// network is central's network provider: a networkprovider of the plugin
	// evpn on a fake NetworkRuntime, whose routes the specs check.
	network *testnetwork.Network
	// stopGoldenBroker stops the golden pool's broker; startGoldenBroker
	// runs a new one.
	stopGoldenBroker func()
)

func TestGoldenPath(t *testing.T) {
	SetDefaultEventuallyPollingInterval(200 * time.Millisecond)
	SetDefaultEventuallyTimeout(60 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "golden path suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme = testenv.Scheme()

	By("starting central with the instance controller, the scheduler and the lifecycle controllers")
	central, centralCfg = testenv.Start(scheme)
	testenv.CreateNetworkClass(ctx, central, "evpn", "evpn")
	Expect(central.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultPoolLeaseNamespace}})).To(Succeed())
	centralMgr, err := ctrl.NewManager(centralCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	Expect((&instance.Reconciler{Client: centralMgr.GetClient()}).SetupWithManager(centralMgr)).To(Succeed())
	Expect((&scheduler.Reconciler{Client: centralMgr.GetClient()}).SetupWithManager(centralMgr)).To(Succeed())
	Expect((&scheduler.ProviderReconciler{Client: centralMgr.GetClient()}).SetupWithManager(centralMgr)).To(Succeed())
	Expect((&lifecycle.Reconciler{
		Client:             centralMgr.GetClient(),
		AdvanceBackoff:     2 * time.Second,
		MaxAdvanceBackoff:  10 * time.Second,
		PrepareTimeout:     prepareTimeout,
		MigrationTimeout:   liveTimeout,
		OfflineStopTimeout: offlineStopTimeout,
		RetryDelay:         retryDelay,
		DrainConcurrency:   1,
	}).SetupWithManager(centralMgr)).To(Succeed())
	// The pools' Lost condition is the CellReconciler's now; this suite's
	// pools get their cells and brokers in A5.6 (plan A).
	testenv.CreateCellNamespaces(ctx, central, "ectobase-cell")
	Expect((&cell.Reconciler{
		Client:      centralMgr.GetClient(),
		APIReader:   centralMgr.GetAPIReader(),
		ClusterRole: "ectobase-cell",
		PoolGrace:   poolGrace,
	}).SetupWithManager(centralMgr)).To(Succeed())
	testenv.RunManager(centralMgr)

	By("starting central's network provider: a networkprovider of the plugin evpn on a fake NetworkRuntime")
	network = testnetwork.Start(central, centralCfg, "evpn")

	By("starting central's storage: the volume scheduler and a volumeprovider on a fake VolumeRuntime")
	storage = teststorage.Start(ctx, central, centralCfg, scheme, "vpool-golden")

	Expect(central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	})).To(Succeed())
	// No status: the pool's capacity reporter reports it.
	Expect(central.Create(ctx, &computev1alpha1.MachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: goldenPool, Labels: map[string]string{"golden": goldenPool}},
	})).To(Succeed())

	By("starting the golden pool's cell with the broker, the host scheduler, the capacity reporter, the hostwatch and the pool Lease renewer")
	pool, poolCell = testenv.StartPool(scheme, goldenPool)
	startGoldenBroker()
	DeferCleanup(func() { stopGoldenBroker() })

	By("starting two computelets on fake hosts of 2 cpu and 2Gi each")
	for _, name := range []string{"host-1", "host-2"} {
		h := newFakeHost(name, goldenPool, pool, poolCell)
		h.start()
		DeferCleanup(func() { h.stop() })
		hosts = append(hosts, h)
	}
})

// startGoldenBroker runs a new broker for the golden pool.
func startGoldenBroker() { stopGoldenBroker = startBroker(poolCell, goldenPool) }

// startBroker runs, against cell with the broker's certificate, what
// cmd/ectobase-broker runs for pool name: the broker, the host scheduler, the capacity reporter,
// the hostwatch and the pool Lease renewer, until the returned func is
// called. Every call builds a new manager, so a spec can stop a pool's
// broker and start it again.
func startBroker(cell *testenv.Cell, name string) func() {
	mgr, err := ctrl.NewManager(cell.BrokerConfig(), ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Brokers run one after another, or side by side, in this process:
		// controller names are otherwise unique per process.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		// The same manager options as cmd/ectobase-broker: Leases are cached
		// in the lease namespace only.
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{runtimev1alpha1.DefaultHostLeaseNamespace: {}}},
		}},
	})
	Expect(err).NotTo(HaveOccurred())
	centralCluster, err := broker.NewCentralCluster(centralCfg, scheme, []string{name})
	Expect(err).NotTo(HaveOccurred())
	Expect(mgr.Add(centralCluster)).To(Succeed())
	pools := sets.New(name)
	Expect((&broker.Reconciler{
		Central:       centralCluster.GetClient(),
		CentralReader: centralCluster.GetAPIReader(),
		Pool:          mgr.GetClient(),
		Pools:         pools,
	}).SetupWithManager(mgr, centralCluster)).To(Succeed())
	Expect((&hostscheduler.Reconciler{
		Client:             mgr.GetClient(),
		LeaseNamespace:     runtimev1alpha1.DefaultHostLeaseNamespace,
		LostHostQuarantine: lostHostQuarantine,
	}).SetupWithManager(mgr)).To(Succeed())
	Expect((&broker.CapacityReporter{
		Central:            centralCluster.GetClient(),
		Pool:               mgr.GetClient(),
		Pools:              pools,
		LeaseNamespace:     runtimev1alpha1.DefaultHostLeaseNamespace,
		LostHostQuarantine: lostHostQuarantine,
	}).SetupWithManager(mgr, centralCluster)).To(Succeed())
	Expect((&hostwatch.Reconciler{
		Client:         mgr.GetClient(),
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
		Grace:          hostGrace,
	}).SetupWithManager(mgr)).To(Succeed())
	Expect(mgr.Add(&broker.PoolLeaseRenewer{
		Central:   centralCluster.GetClient(),
		Pools:     pools,
		Namespace: runtimev1alpha1.DefaultPoolLeaseNamespace,
		Duration:  poolLease,
	})).To(Succeed())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(mgr.Start(ctx)).To(Succeed())
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

// hostSeq numbers the fake hosts, so each gets storage addresses of its own.
var hostSeq atomic.Int64

// newFakeHost serves a fake host named name of pool, in cell, which c (a
// cell admin) reaches; start runs its computelet.
func newFakeHost(name, poolName string, c client.Client, cell *testenv.Cell) *fakeHost {
	n := hostSeq.Add(1)
	machines, network := fake.NewMachineRuntime(), fake.NewNetworkPlugin()
	network.Provider = "evpn"
	h := &fakeHost{
		name:             name,
		storageAddresses: []string{fmt.Sprintf("10.0.%d.%d", n/250, n%250+1), fmt.Sprintf("fd00:10::%x", n)},
		pool:             poolName,
		machineConn:      fake.Serve(GinkgoT(), machines.Register),
		networkConn:      fake.Serve(GinkgoT(), network.Register),
		network:          network,
		rt:               machines,
		client:           c,
		cell:             cell,
	}
	h.machines = machinev1alpha1.NewMachineRuntimeClient(h.machineConn)
	return h
}

// start runs a computelet for h until stop is called, with h's certificate:
// it names h's storage addresses, which the cell admits only so
// (cell-apiserver spec §4.2).
func (h *fakeHost) start() {
	var storage []net.IP
	for _, a := range h.storageAddresses {
		storage = append(storage, net.ParseIP(a))
	}
	pl, err := computelet.New(computelet.Options{
		HostName: h.name,
		Pool:     h.pool,
		Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		},
		Config:           h.cell.HostConfig(h.name, storage...),
		MachineRuntime:   h.machineConn,
		NetworkPlugins:   []computelet.NetworkPluginEndpoint{{Endpoint: "evpn", Conn: h.networkConn}},
		VolumePlugin:     h.volumePluginConn,
		StorageAddresses: h.storageAddresses,
		ResyncInterval:   time.Second,
		LeaseDuration:    hostLease,
		TerminatedGrace:  terminatedGrace,
	})
	Expect(err).NotTo(HaveOccurred())
	pctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(pl.Start(pctx)).To(Succeed())
	}()
	h.stop = func() {
		cancel()
		<-done
	}
}

// returnToService runs h's computelet again and, as an operator would, puts its
// Host back in service: once its Lease is live, a Lost condition the
// hostwatch set while the computelet was away is cleared. A hostwatch pass that
// saw the expired Lease may still land after the first clear, so the host
// must stay in service for a whole grace period. A host that was Lost keeps
// when (status.lostAt), and binds nothing until its quarantine ended: this
// waits for that too.
func (h *fakeHost) returnToService() {
	ctx := context.Background()
	h.start()
	Eventually(func(g Gomega) {
		lease := &coordinationv1.Lease{}
		g.Expect(h.client.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)).To(Succeed())
		g.Expect(testenv.LeaseLive(lease, time.Now())).To(BeTrue())
	}).Should(Succeed())
	Eventually(func(g Gomega) {
		if hostLost(g, h) {
			clear := runtimeac.Host(h.name).WithStatus(runtimeac.HostStatus().WithConditions(returned()))
			g.Expect(h.client.Status().Apply(ctx, clear, client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
		}
		g.Consistently(func(g Gomega) { g.Expect(hostLost(g, h)).To(BeFalse()) }).
			WithTimeout(hostGrace + time.Second).WithPolling(200 * time.Millisecond).Should(Succeed())
	}).WithTimeout(30 * time.Second).Should(Succeed())
	Eventually(func(g Gomega) {
		host := &runtimev1alpha1.Host{}
		g.Expect(h.client.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
		g.Expect(hostscheduler.Quarantined(host, time.Now(), lostHostQuarantine)).To(BeFalse())
	}).WithTimeout(lostHostQuarantine+5*time.Second).Should(Succeed(), "a returned lost host binds nothing until its quarantine ended")
}

// hostLost reports whether h's Host is Lost.
func hostLost(g Gomega, h *fakeHost) bool {
	host := &runtimev1alpha1.Host{}
	g.Expect(h.client.Get(context.Background(), client.ObjectKey{Name: h.name}, host)).To(Succeed())
	return hostscheduler.HostLost(host)
}

// returned is the Lost=False an operator applies to put a host or pool back
// in service.
func returned() *metav1ac.ConditionApplyConfiguration {
	return metav1ac.Condition().WithType(runtimev1alpha1.ConditionLost).WithStatus(metav1.ConditionFalse).
		WithReason("Returned").WithMessage("an operator put it back in service").WithLastTransitionTime(metav1.Now())
}

// withVolumePlugin gives h a fake VolumePlugin; call it before h's computelet starts.
func withVolumePlugin(h *fakeHost) {
	h.volumePlugin = fake.NewVolumePlugin()
	h.stagings = &stagings{volumes: map[string]string{}}
	h.volumePluginConn = &stagingRecorder{ClientConnInterface: fake.Serve(GinkgoT(), h.volumePlugin.Register), s: h.stagings}
}

// stagings maps each attachment id a host's VolumePlugin staged to the volume
// id it staged it for: a staged disk reaches the machine as a block device,
// which names only the attachment.
type stagings struct {
	mu      sync.Mutex
	volumes map[string]string
}

// volume returns the volume id attachment was staged for, "" if none.
func (s *stagings) volume(attachment string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.volumes[attachment]
}

// stagingRecorder is a VolumePlugin connection that records every Stage that
// succeeds on its stagings.
type stagingRecorder struct {
	grpc.ClientConnInterface
	s *stagings
}

func (r *stagingRecorder) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := r.ClientConnInterface.Invoke(ctx, method, args, reply, opts...); err != nil {
		return err
	}
	if req, ok := args.(*volumepluginv1alpha1.StageRequest); ok {
		r.s.mu.Lock()
		r.s.volumes[req.GetAttachmentId()] = req.GetVolumeId()
		r.s.mu.Unlock()
	}
	return nil
}

// routeOf returns the route the network backend prefers for m's eth0, and
// whether it has one.
func routeOf(m *computev1alpha1.Machine) (fake.Route, bool) {
	return network.Backend.Preferred(&corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: "eth0"})
}

// expectRoute waits until the network backend prefers, for each interface
// of m, the central grant of epoch, committed on the node of the host m's
// instance at epoch runs on (that host's NetworkPlugin's), with the mac it
// reported: one route per interface, at the Machine's epoch, where it runs.
func expectRoute(m *computev1alpha1.Machine, epoch int64) {
	Expect(m.Spec.Interfaces).NotTo(BeEmpty())
	Eventually(func(g Gomega) {
		name := fmt.Sprintf("%s.e%d", m.Name, epoch)
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(central.Get(context.Background(), client.ObjectKey{Namespace: m.Namespace, Name: name}, inst)).To(Succeed())
		var h *fakeHost
		for _, candidate := range hosts {
			if candidate.name == inst.Status.Host {
				h = candidate
			}
		}
		g.Expect(h).NotTo(BeNil(), "the instance runs on a golden host")
		for _, iface := range m.Spec.Interfaces {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(context.Background(), client.ObjectKey{Namespace: m.Namespace, Name: name + "." + iface.Name}, na)).To(Succeed())
			g.Expect(na.Status.Binding).NotTo(BeNil(), "the broker reflected the binding of %s", iface.Name)
			g.Expect(na.Status.CommittedEpoch).To(Equal(epoch))
			route, ok := network.Backend.Preferred(&corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: iface.Name})
			g.Expect(ok).To(BeTrue(), "the backend prefers a route for %s", iface.Name)
			g.Expect(route).To(Equal(fake.Route{AttachmentID: string(na.UID), Node: h.network.Node, Mac: na.Status.Binding.Mac}), iface.Name)
		}
	}).Should(Succeed())
}
