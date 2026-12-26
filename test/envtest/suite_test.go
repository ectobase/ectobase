// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package envtest_test runs the whole of core against fake ERI hosts:
//   - central runs the instance controller, the scheduler, the lifecycle
//     controllers (migration included), a networkprovider of the plugin evpn on
//     a fake NetworkRuntime, the volume scheduler and a volumeprovider on a
//     fake VolumeRuntime whose class allows live migration
//   - central runs the CellReconciler and places directly on ComputeCells
//   - the golden cell runs its three processes, each under its own
//     certificate: the broker as its cell's registered principal
//     (broker.Assemble: registration, heartbeat, health report, delivery,
//     capacity), the cell scheduler (hostscheduler.Assemble) and the cell
//     controller manager (hostwatch.Assemble); and two computelets on fake
//     hosts
//
// Some specs start a second cell of their own. The network-plugins
// spec runs its first slice on a cell of its own, cell-slice: three hosts
// with the fake plugins evpn.test and routed.test, and a networkprovider per
// plugin.
package envtest_test

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/centralmanager"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// goldenName is the golden cell's ComputeCell.
const goldenName = "cell-a"

// Recovery timings, short so the recovery specs run in seconds: a host is
// Lost hostGrace after its Lease (hostLease long) expired, a cell cellGrace
// after its heartbeat Lease (cellLease long) did. The Lease is
// renewed every quarter, and long enough that a late renewal on a busy machine
// leaves no gap.
const (
	hostLease = 8 * time.Second
	hostGrace = 2 * time.Second
	cellLease = 12 * time.Second
	cellGrace = 4 * time.Second
	// A cell's broker reports its health every healthInterval; central
	// turns HealthReported False once the sequence stood still for
	// healthDeadline.
	healthInterval = 2 * time.Second
	healthDeadline = 10 * time.Second
	// terminatedGrace is how long a machine stays TERMINATED before its
	// computelet asks central to recover it.
	terminatedGrace = 2 * time.Second
)

// Migration timings: a live target may take prepareTimeout to report its
// endpoint (a delivery, a binding and a boot on a fake host), a live attempt
// liveTimeout; a rolled-back attempt is retried retryDelay later while its trigger persists.
const (
	prepareTimeout = 20 * time.Second
	liveTimeout    = 90 * time.Second
	retryDelay     = 3 * time.Second
)

// assessmentDeadline is how long a provider's assessments may stand still
// before its reports are stale: the suite's providers assess every second.
const assessmentDeadline = 15 * time.Second

// fakeHost is one fake ERI host and the computelet that runs it.
type fakeHost struct {
	name     string
	machines machinev1alpha1.MachineRuntimeClient
	network  *fake.NetworkPlugin
	// rt is the host's fake MachineRuntime: specs set its migration hook and
	// group while it serves.
	rt *fake.MachineRuntime
	// volumePlugin is the host's fake VolumePlugin, which volumePluginConn
	// reaches: its computelet stages every volume on it. stagings records
	// what each attachment id was staged for.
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
	// lease is the Host's Lease duration, hostLease unless a spec sets
	// another before start.
	lease time.Duration
	// journalDir keeps its computelet's journal over a stop, "" for one in memory, and
	// boot is the host's boot, "" for this machine's.
	journalDir, boot string
	// stop stops the host's computelet; start runs a new one.
	stop func()
}

var (
	central client.Client
	// golden is a cell admin's client of the golden cell.
	golden     client.Client
	centralCfg *rest.Config
	// goldenEnv is the golden cell.
	goldenEnv *testenv.Cell
	scheme    *runtime.Scheme
	hosts     []*fakeHost
	storage   *teststorage.Storage
	// network is central's network provider: a networkprovider of the plugin
	// evpn on a fake NetworkRuntime, whose routes the specs check.
	network *testnetwork.Network
	// stopGoldenBroker stops the golden cell's broker; startGoldenBroker
	// runs a new one.
	stopGoldenBroker func()
	// goldenScheduler and goldenControllerManager are the golden cell's
	// other two processes; startGoldenScheduler and
	// startGoldenControllerManager run new ones.
	goldenScheduler, goldenControllerManager *testenv.Process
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
	Expect(client.IgnoreAlreadyExists(central.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultProviderLeaseNamespace}}))).To(Succeed())
	o := centralmanager.Options{
		CellGrace:               cellGrace,
		CellHealthDeadline:      healthDeadline,
		AssessmentDeadline:      assessmentDeadline,
		AdvanceBackoff:          2 * time.Second,
		MaxAdvanceBackoff:       10 * time.Second,
		MigrationPrepareTimeout: prepareTimeout,
		MigrationTimeout:        liveTimeout,
		RetryDelay:              retryDelay,
	}
	centralMgr, err := ctrl.NewManager(centralCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Cache: centralmanager.CacheOptions(o)})
	Expect(err).NotTo(HaveOccurred())
	// The CellReconciler makes each cell's Lease and rights, writes Registered,
	// Connected and HealthReported, and declares a cell Lost once its
	// heartbeat stayed expired for cellGrace (plan A interim).
	testenv.CellClusterRole(ctx, central)
	testenv.CreateCellNamespaces(ctx, central, testenv.CellClusterRoleName)
	Expect(centralmanager.Assemble(centralMgr, o)).To(Succeed())
	testenv.RunManager(centralMgr)

	watching, err := client.NewWithWatch(centralCfg, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
	past.record(watching)

	By("starting central's network provider: a networkprovider of the plugin evpn on a fake NetworkRuntime")
	network = testnetwork.Start(central, centralCfg, "evpn")
	network.FindCells(testenv.NewProviderCells(ctx, central, network.Plugin, network.Plugin))
	testenv.CreateNetworkClass(ctx, central, "evpn", "evpn", networkingv1alpha1.HostFencingRequired)

	By("starting central's storage: a volumeprovider on a fake VolumeRuntime")
	storage = teststorage.StartProvider(ctx, central, centralCfg, "vpool-golden", func(b *fake.VolumeRuntime) {
		b.NeedStatements(func(string) *x509.CertPool { return signing.Roots("") })
	})
	storage.FindCells(testenv.NewProviderCells(ctx, central, storage.Pool, runtimev1alpha1.VolumePoolEnforcer(storage.Pool)))

	Expect(central.Create(ctx, machineClass("small", "1", "1Gi"))).To(Succeed())
	// No status: the cell's capacity reporter reports it. Its label is
	// what the specs' cell selectors match.
	testenv.CreateCell(ctx, central, goldenName, map[string]string{"golden": goldenName}, "10.0.0.0/16", "fd00:10::/64")

	By("starting the golden cell with its broker, a registered cell principal, its cell scheduler and its cell controller manager")
	golden, goldenEnv = testenv.StartCellClient(scheme)
	cells.add(goldenName, golden)
	inCell, err := client.NewWithWatch(goldenEnv.AdminConfig(), client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
	pastInCell.record(inCell)
	startGoldenBroker()
	DeferCleanup(func() { stopGoldenBroker() })
	startGoldenScheduler()
	startGoldenControllerManager()
	DeferCleanup(func() {
		goldenScheduler.Stop()
		goldenControllerManager.Stop()
	})

	By("starting two computelets on fake hosts of 2 cpu and 2Gi each")
	for _, name := range []string{"host-1", "host-2"} {
		h := newFakeHost(name, golden, goldenEnv)
		h.start()
		DeferCleanup(func() { h.stop() })
		hosts = append(hosts, h)
	}
})

// machineClass is a MachineClass of that size.
func machineClass(name, cpu, memory string) *computev1alpha1.MachineClass {
	return &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: computev1alpha1.MachineClassSpec{
		Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)},
	}}
}

// startGoldenBroker runs a new broker for the golden cell, and returns once that
// reported. Until then central shows the report of the one before it, and a new
// broker says nothing of the scheduler before it watched it for a while.
func startGoldenBroker() {
	sequence := func(g Gomega) int64 {
		if h := goldenCell(g).Status.Health; h != nil {
			return h.Sequence
		}
		return 0
	}
	before := sequence(Default)
	startGoldenBrokerUnheard()
	Eventually(func(g Gomega) { g.Expect(sequence(g)).NotTo(Equal(before), "the new broker's report") }).Should(Succeed())
}

// startGoldenBrokerUnheard is startGoldenBroker for a spec in which central cannot be
// asked for the report.
func startGoldenBrokerUnheard() { stopGoldenBroker = startBroker(goldenEnv, goldenName) }

// startGoldenScheduler runs a new cell scheduler in the golden cell.
func startGoldenScheduler() {
	goldenScheduler = testenv.RunCellScheduler(goldenEnv, scheme, testenv.CellProcessOptions{})
}

// startGoldenControllerManager runs a new cell controller manager in the
// golden cell.
func startGoldenControllerManager() {
	goldenControllerManager = testenv.RunCellControllerManager(goldenEnv, scheme, testenv.CellProcessOptions{})
}

// cellConfiguration is every suite cell's CellConfiguration: the default
// with the suite's host grace period.
func cellConfiguration() runtimev1alpha1.CellConfigurationSpec {
	spec := testenv.DefaultCellConfiguration()
	spec.HostGracePeriod.Duration = hostGrace
	// Below the grace period, which must exceed it.
	spec.MaxClockSkew.Duration = 500 * time.Millisecond
	return spec
}

// startBroker runs, against cell with the broker's certificate and against
// central as the registered principal of cell name, what
// cmd/ectobase-broker runs for it (broker.Assemble): the
// registration, the heartbeat, the health report, the delivery and
// reflection, and the capacity reporter, until the returned func is
// called. It first sets the cell's configuration
// (cellConfiguration), as its installer would. Every call builds a new
// manager, so a spec can stop a cell's broker and
// start it again. opts adjust the broker's configuration.
func startBroker(cell *testenv.Cell, name string, opts ...func(*broker.Config)) func() {
	admin, err := client.New(cell.AdminConfig(), client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
	testenv.SetCellConfiguration(context.Background(), admin, cellConfiguration())
	c := brokerConfig(name)
	for _, o := range opts {
		o(&c)
	}
	return testenv.StartBroker(cell, scheme, c)
}

// startCell runs the three processes of cell, the ComputeCell name: its broker
// (startBroker, with opts), its cell scheduler and its cell controller
// manager (testenv.StartCellControllers), until the returned func is called.
func startCell(cell *testenv.Cell, name string, opts ...func(*broker.Config)) func() {
	stopBroker := startBroker(cell, name, opts...)
	stopControllers := testenv.StartCellControllers(cell, scheme)
	return func() {
		stopControllers()
		stopBroker()
	}
}

// brokerConfig is the configuration of cell name's broker in this suite.
func brokerConfig(name string) broker.Config {
	return broker.Config{
		Cell:              name,
		CentralConfig:     testenv.ReconciledCellPrincipal(context.Background(), central, name),
		HeartbeatDuration: cellLease,
		Health:            broker.Cadence{Interval: healthInterval},
	}
}

// hostSeq numbers the fake hosts, so each gets storage addresses of its own.
var hostSeq atomic.Int64

// signing has the CA of the statements that the fake hosts' VolumePlugins sign
// for the suite's storage: one for all cells, as a host is made before its cell
// is registered. release_test.go has one per cell.
var signing = fake.NewCellCAs()

// migrationLink carries every fake host's migrations to their targets, which
// receive them paused.
var migrationLink = fake.NewMigrationLink()

// fakeHostTrust is the number of the bundle of CAs that every fake host has: it is never
// behind its cell. A spec may have the cell count on another one, which never goes
// down again.
const fakeHostTrust = math.MaxInt64

// newFakeHost serves a fake host named name in cell, which c (a cell
// admin) reaches; start runs its computelet. Its addresses are the golden
// cell's; elsewhere gives it others.
func newFakeHost(name string, c client.Client, cell *testenv.Cell) *fakeHost {
	n := hostSeq.Add(1)
	machines, network := fake.NewMachineRuntime(), fake.NewNetworkPlugin()
	machines.Link(migrationLink)
	machines.SetTrustNumber(fakeHostTrust)
	network.Provider = "evpn"
	h := &fakeHost{
		name:             name,
		storageAddresses: []string{fmt.Sprintf("10.0.%d.%d", n/250, n%250+1), fmt.Sprintf("fd00:10::%x", n)},
		machineConn:      &timedConn{ClientConnInterface: fake.Serve(GinkgoT(), machines.Register), host: name},
		networkConn:      &timedConn{ClientConnInterface: fake.Serve(GinkgoT(), network.Register), host: name},
		network:          network,
		rt:               machines,
		client:           c,
		cell:             cell,
		lease:            hostLease,
		volumePlugin:     fake.NewVolumePlugin(),
		stagings:         &stagings{connections: map[string]*corev1alpha1.VolumeConnection{}, volumes: map[string]string{}},
	}
	// Every Stage and Promote of a host is checked against the storage
	// backend: the host its attachment is authorized on, and the credential.
	h.volumePlugin.Authority, h.volumePlugin.CheckCredential = storage.Backend.Hosts, storage.Backend.CheckCredential
	// It lets go of an attachment by its plugin's word, as every real host does.
	h.volumePlugin.Backend, h.volumePlugin.Signer = storage.Backend, signing.Signer("", name)
	h.volumePluginConn = &stagingRecorder{ClientConnInterface: fake.Serve(GinkgoT(), h.volumePlugin.Register), s: h.stagings}
	h.machines = machinev1alpha1.NewMachineRuntimeClient(h.machineConn)
	return h
}

// elsewhere gives h addresses outside the golden cell, before it starts, and
// returns the host ranges of a cell whose only host it is.
func (h *fakeHost) elsewhere() (ranges []string) {
	n := hostSeq.Add(1)
	h.storageAddresses = []string{fmt.Sprintf("10.1.%d.%d", n/250, n%250+1), fmt.Sprintf("fd00:11::%x", n)}
	return []string{h.storageAddresses[0] + "/32", h.storageAddresses[1] + "/128"}
}

// start runs a computelet for h until stop is called, with h's certificate:
// it names h's storage addresses, which the cell admits only so
// (cell-apiserver spec §4.2).
func (h *fakeHost) start() {
	var storage []net.IP
	for _, a := range h.storageAddresses {
		storage = append(storage, net.ParseIP(a))
	}
	opts := computelet.Options{
		HostName: h.name,
		Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		},
		Config:           h.cell.HostConfig(h.name, storage...),
		MachineRuntime:   h.machineConn,
		Plugins:          []computelet.PluginEndpoint{{Endpoint: "evpn", Conn: h.networkConn}, {Endpoint: "volumes", Conn: h.volumePluginConn}},
		StorageAddresses: h.storageAddresses,
		ResyncInterval:   time.Second,
		LeaseDuration:    h.lease,
		TerminatedGrace:  terminatedGrace,
		JournalDir:       h.journalDir,
		BootID:           h.boot,
	}
	pl, err := computelet.New(opts)
	Expect(err).NotTo(HaveOccurred())
	pctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		// As its supervisor does, a computelet whose Host was replaced
		// (its session ended) is run again: a new session, for the new
		// incarnation (cell allocation and fencing design §4.19).
		// At most a few incarnations per spec: a computelet that keeps
		// ending is a failure, not a loop.
		for range 10 {
			err := pl.Start(pctx)
			if !errors.Is(err, computelet.ErrHostReplaced) || pctx.Err() != nil {
				Expect(err).To(Succeed())
				return
			}
			pl, err = computelet.New(opts)
			Expect(err).NotTo(HaveOccurred())
		}
		Fail("the computelet session ended 10 times: its Host keeps being replaced")
	}()
	h.stop = func() {
		cancel()
		<-done
	}
}

// returnToService runs h's computelet again, and waits until its Host takes
// instances again: its Lease live, and a loss declared while the computelet was away
// taken back by the hostwatch as the host has returned. Central learns of the return last, from
// the cell's next report: until then it takes the living host for lost.
func (h *fakeHost) returnToService() {
	ctx := context.Background()
	h.start()
	Eventually(func(g Gomega) {
		lease := &coordinationv1.Lease{}
		g.Expect(h.client.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)).To(Succeed())
		g.Expect(lease.Annotations).NotTo(HaveKey(runtimev1alpha1.AnnotationLost))
		g.Expect(testenv.LeaseLive(lease, time.Now())).To(BeTrue())
		g.Expect(hostLost(g, h)).To(BeFalse())
		host := &runtimev1alpha1.Host{}
		g.Expect(h.client.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
		g.Expect(host.Status.HostGeneration).NotTo(BeNil())
		cells := &computev1alpha1.ComputeCellList{}
		g.Expect(central.List(ctx, cells)).To(Succeed())
		g.Expect(slices.ContainsFunc(cells.Items, func(c computev1alpha1.ComputeCell) bool {
			return slices.ContainsFunc(c.Status.Hosts, func(c computev1alpha1.CellHost) bool {
				return c.UID == host.UID && c.Generation == host.Status.HostGeneration.Name && !c.Lost
			})
		})).To(BeTrue(), "central lists the host as alive")
	}).WithTimeout(30 * time.Second).Should(Succeed())
}

// hostLost reports whether h's Host is Lost.
func hostLost(g Gomega, h *fakeHost) bool {
	host := &runtimev1alpha1.Host{}
	g.Expect(h.client.Get(context.Background(), client.ObjectKey{Name: h.name}, host)).To(Succeed())
	return hosteligibility.Lost(host)
}

// stagings maps each attachment id a host's VolumePlugin staged to the volume
// id it staged it for, and to the connection it staged it with: a staged disk
// reaches the machine as a block device, which names only the attachment.
type stagings struct {
	mu          sync.Mutex
	volumes     map[string]string
	connections map[string]*corev1alpha1.VolumeConnection
}

// connection returns the connection the staged device dev was staged with.
func (s *stagings) connection(dev *corev1alpha1.VolumeDevice) *corev1alpha1.VolumeConnection {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connections[strings.TrimPrefix(dev.GetBlockPath(), "/dev/fake/")]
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
		r.s.connections[req.GetAttachmentId()] = req.GetConnection()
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
// of m, the grant of run n, committed with the binding the
// NetworkPlugin of the host that run is on answers for it:
// one route per interface, at the Machine's epoch, where it runs.
func expectRoute(m *computev1alpha1.Machine, n int64) {
	GinkgoHelper()
	Expect(m.Spec.Interfaces).NotTo(BeEmpty())
	Eventually(func(g Gomega) {
		x := runOf(g, m, n)
		g.Expect(x.Spec.HostRef).NotTo(BeNil())
		i := slices.IndexFunc(hosts, func(h *fakeHost) bool { return h.name == x.Spec.HostRef.Name })
		g.Expect(i).To(BeNumerically(">=", 0), "the instance runs on a golden host")
		for _, iface := range m.Spec.Interfaces {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(golden.Get(context.Background(), runKey(m, n, iface.Name), na)).To(Succeed())
			g.Expect(na.Status.Binding).NotTo(BeNil(), "the computelet reported the binding of %s", iface.Name)
			g.Expect(na.Status.CommittedEpoch).To(Equal(runEpoch(n)))
			route, ok := network.Backend.Preferred(&corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: iface.Name})
			g.Expect(ok).To(BeTrue(), "the backend prefers a route for %s", iface.Name)
			id := na.BackendAttachmentID()
			g.Expect(route).To(Equal(fake.Route{AttachmentID: id, Binding: string(hosts[i].network.Binding(id))}), iface.Name)
		}
	}).Should(Succeed())
}

// timedConn is a host's ERI connection that, while a spec records calls
// (recordCalls), records each call's host, method, start and end, and its
// reply (the downtime measurement, measure_test.go).
type timedConn struct {
	grpc.ClientConnInterface
	host string
	// keeps: every DeleteMachine and DetachVolume fails, unsent.
	keeps atomic.Bool
}

// keepMachines makes h's machine runtime unable to delete a machine or to take a
// volume from one, or able again.
func (h *fakeHost) keepMachines(keep bool) { h.machineConn.(*timedConn).keeps.Store(keep) }

// call is one ERI call a timedConn recorded.
type call struct {
	host, method string
	start, end   time.Time
	reply        any
	err          error
}

var (
	callsMu   sync.Mutex
	callLog   []call
	recording atomic.Bool
)

// recordCalls records every fake host's ERI calls until the returned stop
// is called, which returns them.
func recordCalls() (stop func() []call) {
	callsMu.Lock()
	callLog = nil
	callsMu.Unlock()
	recording.Store(true)
	return func() []call {
		recording.Store(false)
		callsMu.Lock()
		defer callsMu.Unlock()
		return callLog
	}
}

func (c *timedConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if c.keeps.Load() && (method == machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName ||
		method == machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName) {
		return status.Errorf(codes.Internal, "the test has %s fail", method)
	}
	if !recording.Load() {
		return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	}
	start := time.Now()
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	callsMu.Lock()
	callLog = append(callLog, call{host: c.host, method: method, start: start, end: time.Now(), reply: reply, err: err})
	callsMu.Unlock()
	return err
}
