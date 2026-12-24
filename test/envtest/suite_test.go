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
// The cell loss spec starts a second cell of its own. The network-plugins
// spec runs its first slice on a cell of its own, cell-slice: three hosts
// with the fake plugins evpn.test and routed.test, and a networkprovider per
// plugin.
package envtest_test

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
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
// after its heartbeat Lease (cellLease long) did. The Lease is also the cell's
// execution authority, of which consumers leave 3s for skew and margin
// (cellauthority): it is renewed every quarter, and long enough that a late
// renewal on a busy machine leaves no gap, in which a migration target
// refuses its attempt. A host declared Lost binds nothing
// for lostHostQuarantine after, even once it is back in service.
const (
	hostLease          = 8 * time.Second
	hostGrace          = 2 * time.Second
	cellLease          = 12 * time.Second
	cellGrace          = 4 * time.Second
	lostHostQuarantine = 5 * time.Second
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
	// The CellReconciler makes each cell's principal, writes Registered,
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
	testenv.CreateNetworkClass(ctx, central, "evpn", "evpn", networkingv1alpha1.HostFencingRequired)

	By("starting central's storage: a volumeprovider on a fake VolumeRuntime")
	storage = teststorage.StartProvider(ctx, central, centralCfg, "vpool-golden", func(b *fake.VolumeRuntime) {
		b.NeedStatements(func(string) *x509.CertPool { return signing.Roots("") })
	})

	Expect(central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	})).To(Succeed())
	// No status: the cell's capacity reporter reports it. Its label is
	// what the specs' cell selectors match.
	testenv.CreateCell(ctx, central, goldenName, map[string]string{"golden": goldenName}, "10.0.0.0/16", "fd00:10::/64")

	By("starting the golden cell with its broker, a registered cell principal, its cell scheduler and its cell controller manager")
	golden, goldenEnv = testenv.StartCellClient(scheme)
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

// startGoldenBroker runs a new broker for the golden cell.
func startGoldenBroker() { stopGoldenBroker = startBroker(goldenEnv, goldenName) }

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
// with the suite's host grace period and lost-host quarantine.
func cellConfiguration() runtimev1alpha1.CellConfigurationSpec {
	spec := testenv.DefaultCellConfiguration()
	spec.HostGracePeriod.Duration = hostGrace
	spec.LostHostQuarantine.Duration = lostHostQuarantine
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
// manager and mints a new token, so a spec can stop a cell's broker and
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

// newFakeHost serves a fake host named name in cell, which c (a cell
// admin) reaches; start runs its computelet. Its addresses are the golden
// cell's; elsewhere gives it others.
func newFakeHost(name string, c client.Client, cell *testenv.Cell) *fakeHost {
	n := hostSeq.Add(1)
	machines, network := fake.NewMachineRuntime(), fake.NewNetworkPlugin()
	machines.Link(migrationLink)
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
			if errors.Is(err, computelet.ErrHostLost) && pctx.Err() == nil {
				// The incarnation was declared lost (design §4.21): every
				// session of it ends until an operator removes the Lease's
				// lost marker (returnToService). A supervisor restarts it
				// with a backoff; here the next session waits for the
				// marker to go.
				if !h.waitUnmarked(pctx) {
					return
				}
			} else if !errors.Is(err, computelet.ErrHostReplaced) || pctx.Err() != nil {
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

// returnToService runs h's computelet again and, as an operator would, puts its
// Host back in service: once its Lease is live, a Lost condition the
// hostwatch set while the computelet was away is cleared. A hostwatch pass that
// saw the expired Lease may still land after the first clear, so the host
// must stay in service for a whole grace period. A host that was Lost keeps
// when (status.lostAt), and binds nothing until its quarantine ended: this
// waits for that too.
func (h *fakeHost) returnToService() {
	ctx := context.Background()
	// The hostwatch's decision is on the Lease (design §4.21): while the
	// lost marker names the incarnation, the cell refuses its renewals and
	// the hostwatch declares it Lost again. The operator removes it first.
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}}
	err := h.client.Patch(ctx, lease, client.RawPatch(types.MergePatchType,
		[]byte(`{"metadata":{"annotations":{"`+runtimev1alpha1.AnnotationLost+`":null}}}`)))
	Expect(client.IgnoreNotFound(err)).To(Succeed())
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
		g.Expect(hosteligibility.Quarantined(host, time.Now(), cellConfiguration())).To(BeFalse())
	}).WithTimeout(lostHostQuarantine+5*time.Second).Should(Succeed(), "a returned lost host binds nothing until its quarantine ended")
}

// hostLost reports whether h's Host is Lost.
func hostLost(g Gomega, h *fakeHost) bool {
	host := &runtimev1alpha1.Host{}
	g.Expect(h.client.Get(context.Background(), client.ObjectKey{Name: h.name}, host)).To(Succeed())
	return hosteligibility.Lost(host)
}

// returned is the Lost=False an operator applies to put a host or cell back
// in service.
func returned() *metav1ac.ConditionApplyConfiguration {
	return metav1ac.Condition().WithType(runtimev1alpha1.ConditionLost).WithStatus(metav1.ConditionFalse).
		WithReason("Returned").WithMessage("an operator put it back in service").WithLastTransitionTime(metav1.Now())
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
// of m, the central grant of epoch, committed with the binding the
// NetworkPlugin of the host m's instance at epoch runs on answers for it:
// one route per interface, at the Machine's epoch, where it runs.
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
			g.Expect(route).To(Equal(fake.Route{AttachmentID: string(na.UID), Binding: string(h.network.Binding(string(na.UID)))}), iface.Name)
		}
	}).Should(Succeed())
}

// waitUnmarked waits until h's Lease carries no lost marker (design §4.21),
// as an operator's returnToService leaves it: false if ctx ended first.
func (h *fakeHost) waitUnmarked(ctx context.Context) bool {
	for {
		lease := &coordinationv1.Lease{}
		err := h.client.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)
		if apierrors.IsNotFound(err) || (err == nil && lease.Annotations[runtimev1alpha1.AnnotationLost] == "") {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(500 * time.Millisecond):
		}
	}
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
