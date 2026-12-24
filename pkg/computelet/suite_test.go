// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const testCell = "cell-a"

// defaultStorageAddress is the storage address of a computelet whose spec
// configures none.
const defaultStorageAddress = "10.0.0.1"

var (
	pool    client.Client
	cell    *testenv.Cell
	hostSeq atomic.Int32
)

func TestComputelet(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "computelet suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	pool, cell = testenv.StartCellClient(testenv.Scheme())
	// The suite runs no broker: the cell holds execution authority
	// throughout, but where a spec takes it away.
	cell.GrantAuthority(context.Background())
})

func resources(cpu, mem string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}
}

// fakeHost is one fake ERI host for one spec: a MachineRuntime and a
// NetworkPlugin, each served in memory. Hosts, and the Leases named after them,
// are cluster-wide, so every fake host gets a fresh name.
type fakeHost struct {
	name     string
	machines *fake.MachineRuntime
	network  *fake.NetworkPlugin
	// calls records every ERI call the computelet makes but Identity's, in order,
	// across both endpoints.
	calls *callLog
	// machineConn and networkConn record calls; rawMachines does not.
	machineConn, networkConn grpc.ClientConnInterface
	rawMachines              machinev1alpha1.MachineRuntimeClient
	// volumePlugin is the host's VolumePlugin; the computelet stages every
	// volume on it, and its calls are recorded too.
	volumePlugin     *fake.VolumePlugin
	volumePluginConn grpc.ClientConnInterface
}

// migrationLink links every fake host's MachineRuntime (see newFakeHost).
var migrationLink = fake.NewMigrationLink()

// newFakeHost serves a fresh fake host until the spec ends. mutate adjusts
// the fakes before they serve.
func newFakeHost(mutate ...func(*fakeHost)) *fakeHost {
	h := &fakeHost{
		name:     fmt.Sprintf("host-%d", hostSeq.Add(1)),
		machines: fake.NewMachineRuntime(),
		network:  fake.NewNetworkPlugin(),
		calls:    &callLog{},

		volumePlugin: fake.NewVolumePlugin(),
	}
	h.network.Provider = "evpn"
	for _, m := range mutate {
		m(h)
	}
	// Every fake host receives migrations paused, as a host whose runtime
	// advertises eri.ectobase.dev/migration-paused-receive does.
	h.machines.Link(migrationLink)
	machines := fake.Serve(GinkgoT(), h.machines.Register)
	h.machineConn = &recorder{ClientConnInterface: machines, log: h.calls}
	h.networkConn = &recorder{ClientConnInterface: fake.Serve(GinkgoT(), h.network.Register), log: h.calls}
	h.volumePluginConn = &recorder{ClientConnInterface: fake.Serve(GinkgoT(), h.volumePlugin.Register), log: h.calls}
	h.rawMachines = machinev1alpha1.NewMachineRuntimeClient(machines)
	// The Host exists from the start, as its computelet registers it: copies
	// are bound to its incarnation (spec.hostRef.uid), which its computelet
	// then holds them on (cell allocation and fencing design §4.14).
	hc, err := client.New(cell.HostConfig(h.name, net.ParseIP(defaultStorageAddress)), client.Options{Scheme: testenv.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	Expect(hc.Apply(context.Background(), runtimeac.Host(h.name).
		WithLabels(map[string]string{"zone": "a"}).
		WithSpec(runtimeac.HostSpec().WithResources(resources("4", "8Gi"))),
		client.FieldOwner(computelet.FieldManager), client.ForceOwnership)).To(Succeed())
	return h
}

// start runs a computelet for h against the cell, with h's certificate,
// until the spec ends. The returned stop cancels it and waits for it to
// exit. mutate adjusts the computelet's options.
func (h *fakeHost) start(mutate ...func(*computelet.Options)) (stop func()) {
	opts := computelet.Options{
		HostName:       h.name,
		Resources:      resources("4", "8Gi"),
		Labels:         map[string]string{"zone": "a"},
		MachineRuntime: h.machineConn,
		Plugins:        []computelet.PluginEndpoint{{Endpoint: "evpn", Conn: h.networkConn}, {Endpoint: "volumes", Conn: h.volumePluginConn}},
		ResyncInterval: time.Second,
		LeaseDuration:  4 * time.Second,
	}

	for _, m := range mutate {
		m(&opts)
	}
	// The cell admits only the storage addresses the host's certificate
	// names (cell-apiserver spec §4.2): a computelet runs with the ones its
	// certificate carries, as the chart's per-host Deployments do.
	if len(opts.StorageAddresses) == 0 {
		opts.StorageAddresses = []string{defaultStorageAddress}
	}
	var storage []net.IP
	for _, a := range opts.StorageAddresses {
		storage = append(storage, net.ParseIP(a))
	}
	opts.Config = cell.HostConfig(opts.HostName, storage...)
	p, err := computelet.New(opts)
	Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		// As its supervisor does, a computelet whose Host was replaced is
		// run again: a new session, for the new incarnation.
		// At most a few incarnations per spec: a computelet that keeps
		// ending is a failure, not a loop.
		for range 10 {
			err := p.Start(ctx)
			if !errors.Is(err, computelet.ErrHostReplaced) || ctx.Err() != nil {
				Expect(err).To(Succeed())
				return
			}
			p, err = computelet.New(opts)
			Expect(err).NotTo(HaveOccurred())
		}
		Fail("the computelet session ended 10 times: its Host keeps being replaced")
	}()
	stop = func() {
		cancel()
		<-done
	}
	DeferCleanup(stop)
	return stop
}

// machineCount is how many machines the fake MachineRuntime holds.
func (h *fakeHost) machineCount() int {
	resp, err := h.rawMachines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	Expect(err).NotTo(HaveOccurred())
	return len(resp.GetMachines())
}

type call struct {
	Method  string
	Request proto.Message
}

type callLog struct {
	mu    sync.Mutex
	calls []call
	// faults answer calls to a method with an error instead of the fake.
	faults map[string]error
	// hangs make calls to a method block until their context is done.
	hangs map[string]bool
}

// hang makes every later call to method block until its context is done, as
// a wedged endpoint's would (on), or lets the calls through again (off).
func (l *callLog) hang(method string, on bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.hangs == nil {
		l.hangs = map[string]bool{}
	}
	l.hangs[method] = on
}

func (l *callLog) hanging(method string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.hangs[method]
}

// failWith makes every later call to method fail with err, without reaching
// the fake; a nil err lets the calls through again.
func (l *callLog) failWith(method string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.faults == nil {
		l.faults = map[string]error{}
	}
	if err == nil {
		delete(l.faults, method)
		return
	}
	l.faults[method] = err
}

func (l *callLog) fault(method string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.faults[method]
}

// count is how many calls to method were made.
func (l *callLog) count(method string) int {
	n := 0
	for _, m := range l.methods() {
		if m == method {
			n++
		}
	}
	return n
}

func (l *callLog) add(c call) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, c)
}

func (l *callLog) all() []call {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// butReads are the calls but GetMachine, which every pass makes: it reads the
// machine, and changes nothing on the host.
func (l *callLog) butReads() []call {
	return slices.DeleteFunc(l.all(), func(c call) bool { return c.Method == machinev1alpha1.MachineRuntime_GetMachine_FullMethodName })
}

// methods returns the methods called, in order.
func (l *callLog) methods() []string {
	var methods []string
	for _, c := range l.all() {
		methods = append(methods, c.Method)
	}
	return methods
}

// last returns the request of the last call to method, or nil.
func (l *callLog) last(method string) proto.Message {
	calls := l.all()
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Method == method {
			return calls[i].Request
		}
	}
	return nil
}

// recorder is a client connection that records every call but Identity's,
// and fails the calls its log has a fault for.
type recorder struct {
	grpc.ClientConnInterface
	log *callLog
}

var identityMethods = "/" + identityv1alpha1.Identity_ServiceDesc.ServiceName + "/"

// listMachines is the heartbeat's runtime inventory call (B7.4b.16's minimal
// path), left out of the log as the endpoint checks are: the instance
// reconciler never lists.
var listMachines = "/" + machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName + "/ListMachines"

func (r *recorder) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if msg, ok := args.(proto.Message); ok && !strings.HasPrefix(method, identityMethods) && method != listMachines {
		r.log.add(call{Method: method, Request: proto.Clone(msg)})
	}
	if err := r.log.fault(method); err != nil {
		return err
	}
	if r.log.hanging(method) {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	return r.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}
