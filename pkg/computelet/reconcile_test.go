// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
)

// These tests drive the reconciler directly, against a fake client whose
// applies an interceptor answers, and against eri/fake hosts. They cover the
// races the pool envtest cannot make happen on demand.

const testHost = "host-a"

// testGeneration is the host's, in its boot "boot-1".
const testGeneration = "boot-1.x"

// newVolumePlugin is a fake plugin of that boot.
func newVolumePlugin() *fake.VolumePlugin {
	p := fake.NewVolumePlugin()
	p.SetBoot("boot-1")
	return p
}

// testNode is what names testHost in the bindings of testHost's fake NetworkPlugin.
const testNode = "fake-node-a"

// boundInstance is an execution bound to testHost, with one interface whose grant is
// web.eth0. Its volume is disk, whose grant the harness has
// by itself (see withDisk), unless a spec names others (withVolumes).
func boundInstance(mutate ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "ci-web", Labels: map[string]string{runtimev1alpha1.LabelHost: testHost}},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef:    runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-web")},
			Epoch:         1,
			Role:          runtimev1alpha1.RoleExecution,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e0", UID: "a-web"},
			Power:         runtimev1alpha1.PowerOn,
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
			HostRef:    &runtimev1alpha1.HostReference{Name: testHost, UID: "host-uid", Generation: testGeneration},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}},
			Volumes:    []runtimev1alpha1.InstanceVolume{{Name: itsDisk, AttachmentName: "web." + itsDisk}},
		},
	}
	for _, m := range mutate {
		m(inst)
	}
	if (inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget || inst.Status.Migration != nil && inst.Status.Migration.Endpoint != "") && inst.Spec.Migration == nil {
		// A migration target receives the attempt central started it for.
		inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: receivedAttempt}
	}
	return inst
}

// itsDisk is the volume of boundInstance.
const itsDisk = "disk"

// withDisk is objs, and the grant of an instance's disk if one of them is an instance with it.
func withDisk(objs []client.Object) []client.Object {
	for _, obj := range objs {
		if inst, ok := obj.(*runtimev1alpha1.MachineInstance); ok && slices.ContainsFunc(inst.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.Name == itsDisk }) {
			return append(slices.Clone(objs), volumeGrant(itsDisk, connected, boundTo(inst)))
		}
	}
	return objs
}

// boundTo makes a volume's grant one of inst: at its epoch and in its mode, with its
// binding in the cell's record and authorized by the volume's provider.
func boundTo(inst *runtimev1alpha1.MachineInstance) func(*runtimev1alpha1.VolumeAttachment) {
	return func(va *runtimev1alpha1.VolumeAttachment) {
		va.OwnerReferences[0].Controller = new(true)
		va.Spec.Epoch, va.Status.PromotedEpoch = inst.Spec.Epoch, inst.Spec.Epoch
		b, a := va.Status.HostBinding, va.Status.Authorization
		b.InstanceUID, b.MachineEpoch, b.HostRef = inst.UID, inst.Spec.Epoch, *inst.Spec.HostRef
		a.HostRef = b.HostRef
		if inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
			va.Spec.Mode, va.Status.PromotedEpoch = runtimev1alpha1.GrantModeMigrationTarget, 0
		}
	}
}

// boundGrant is web.eth0, labelled for testHost, Ready at epoch 1.
func boundGrant(mutate ...func(*runtimev1alpha1.NetworkAttachment)) *runtimev1alpha1.NetworkAttachment {
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.eth0", UID: "pool-web-eth0", Labels: map[string]string{runtimev1alpha1.LabelHost: testHost},
			OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: "web", UID: "ci-web"}}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: "evpn", InstanceName: "web", InstanceUID: "ci-web", Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e0", UID: "a-web", GrantUID: "cn-web-eth0"},
		},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx"), Conditions: handedOver()},
	}
	for _, m := range mutate {
		m(na)
	}
	return na
}

// harness is a reconciler on a fake client and a fake host. Applies never
// reach the fake client: applyErr decides each apply's answer, and every
// apply that succeeds is recorded. A finalizer drop (a JSON patch, see
// applyutil.DropFinalizer) is taken as an apply of no finalizer to its
// object, and is answered and recorded as one.
type harness struct {
	r        *instanceReconciler
	machines *fake.MachineRuntime
	network  *fake.NetworkPlugin
	machineC machinev1alpha1.MachineRuntimeClient
	networkC networkpluginv1alpha1.NetworkPluginClient
	// machineConn is the reconciler's MachineRuntime connection, counted.
	machineConn grpc.ClientConnInterface
	// volumePlugin is the host's VolumePlugin, whose calls calls counts.
	// volumePluginC reaches it uncounted, through the reconciler's journal,
	// which so knows what it stages (see Journal.StagedBy).
	volumePlugin  *fake.VolumePlugin
	volumePluginC volumepluginv1alpha1.VolumePluginClient
	volumeConn    grpc.ClientConnInterface
	// calls counts the reconciler's ERI calls.
	calls *methodLog

	mu       sync.Mutex
	applyErr func(obj runtime.ApplyConfiguration) error
	applied  []runtime.ApplyConfiguration
	// allocation, when set, changes the record the reconciler reads of
	// testHost (see allocationView); nil leaves it allocating every
	// instance as it is.
	allocation func(*runtimev1alpha1.HostAllocation)
	// allocationRead, when set, is called on each read of the record.
	allocationRead func()
	// networkConn reaches the fake NetworkPlugin uncounted.
	networkConn grpc.ClientConnInterface
	// hostView, when set, changes the Host the reconciler reads: its
	// inventory, say.
	hostView func(*runtimev1alpha1.Host)
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h := &harness{machines: fake.NewMachineRuntime(), network: fake.NewNetworkPlugin()}
	h.network.Node = testNode
	apply := func(obj runtime.ApplyConfiguration) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.applyErr != nil {
			if err := h.applyErr(obj); err != nil {
				return err
			}
		}
		h.applied = append(h.applied, obj)
		return nil
	}
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(withDisk(objs)...).
		WithStatusSubresource(&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: h.allocationView,
			Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
				return apply(obj)
			},
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				return apply(obj)
			},
			Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, patch client.Patch, _ ...client.PatchOption) error {
				if patch.Type() != types.JSONPatchType {
					return fmt.Errorf("unexpected %s patch of %s", patch.Type(), obj.GetName())
				}
				switch o := obj.(type) {
				case *runtimev1alpha1.MachineInstance:
					return apply(runtimeac.MachineInstance(o.Name, o.Namespace))
				case *runtimev1alpha1.NetworkAttachment:
					return apply(runtimeac.NetworkAttachment(o.Name, o.Namespace))
				case *runtimev1alpha1.VolumeAttachment:
					// What the host says of its release goes with it, in the same patch.
					raw, err := patch.Data(obj)
					if err != nil {
						return err
					}
					return apply(volumePatch(raw, o))
				default:
					return fmt.Errorf("unexpected patch of %T", obj)
				}
			},
		}).Build()
	machines, network := fake.Serve(t, h.machines.Register), fake.Serve(t, h.network.Register)
	h.calls = &methodLog{}
	h.volumePlugin = newVolumePlugin()
	h.volumeConn = fake.Serve(t, h.volumePlugin.Register)
	journal := OpenJournal("")
	h.volumePluginC = volumepluginv1alpha1.NewVolumePluginClient(NewSession(journal).Conn(h.volumeConn, fakeVolumes))
	eps := &endpoints{generation: testGeneration}
	eps.set(true, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
		map[string]pluginConn{"evpn": tapPlugin("evpn", &countingConn{ClientConnInterface: network, log: h.calls})},
		map[string]volumeConn{fakeVolumes: volumesOn(journal, fakeVolumes, &countingConn{ClientConnInterface: h.volumeConn, log: h.calls})})
	// Its MachineRuntime has the whole live-migration protocol (a spec takes
	// it away with eps.setRuntime).
	eps.setRuntime(liveRuntime)
	h.machineC = machinev1alpha1.NewMachineRuntimeClient(&orderedConn{machines})
	h.machineConn = &countingConn{ClientConnInterface: machines, log: h.calls}
	h.networkC = networkpluginv1alpha1.NewNetworkPluginClient(network)
	h.networkConn = network
	h.r = &instanceReconciler{
		Client:        c,
		reader:        c,
		host:          testHost,
		resync:        DefaultResyncInterval,
		restage:       DefaultRestageInterval,
		migrationPoll: DefaultMigrationPollInterval,
		callTimeout:   DefaultCallTimeout,
		eps:           eps,
		machines:      machinev1alpha1.NewMachineRuntimeClient(&orderedConn{h.machineConn}),
		journal:       journal,
	}
	return h
}

// fakeVolumes is the name of the harness's volume plugin.
const fakeVolumes = "fake.ectobase.dev"

// volumesOn is the ready volume plugin name on conn, which serves the driver
// "fake", its calls journaled by j as the computelet's are.
func volumesOn(j *Journal, name string, conn grpc.ClientConnInterface) volumeConn {
	return volumeConn{HostVolumePlugin: HostVolumePlugin{Endpoint: name, Name: name, Drivers: []string{"fake"}, Ready: true},
		client: volumepluginv1alpha1.NewVolumePluginClient(NewSession(j).Conn(conn, name))}
}

// serveVolumes makes the host have the volume plugins plugins, and only
// them, as a beat would.
func (r *instanceReconciler) serveVolumes(plugins ...volumeConn) {
	volumes := map[string]volumeConn{}
	for _, p := range plugins {
		volumes[p.Name] = p
	}
	r.eps.set(true, r.eps.DeviceKinds(), r.eps.plugins, volumes)
}

// methodLog counts the ERI calls the reconciler makes, by full method name,
// keeps their order and each method's last request, and fails the methods
// it has a fault for. The harness's own setup calls, through machineC,
// networkC and volumePluginC, are not counted.
type methodLog struct {
	mu     sync.Mutex
	counts map[string]int
	faults map[string]error
	order  []string
	last   map[string]proto.Message
}

func (l *methodLog) count(method string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.counts[method]
}

// methods returns the methods called, in order.
func (l *methodLog) methods() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.order)
}

// lastRequest returns the request of the last call to method, or nil.
func (l *methodLog) lastRequest(method string) proto.Message {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last[method]
}

// failWith makes every later call to method fail with err; nil lets the
// calls through again.
func (l *methodLog) failWith(method string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.faults == nil {
		l.faults = map[string]error{}
	}
	l.faults[method] = err
}

// failFor is failWith for the calls of one attachment.
func (l *methodLog) failFor(method, attachment string, err error) {
	l.failWith(method+" "+attachment, err)
}

func (l *methodLog) called(method string, req any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.counts == nil {
		l.counts, l.last = map[string]int{}, map[string]proto.Message{}
	}
	l.counts[method]++
	l.order = append(l.order, method)
	if msg, ok := req.(proto.Message); ok {
		l.last[method] = proto.Clone(msg)
	}
	if of, ok := req.(interface{ GetAttachmentId() string }); ok {
		if err := l.faults[method+" "+of.GetAttachmentId()]; err != nil {
			return err
		}
	}
	return l.faults[method]
}

// countingConn records every call on its methodLog.
type countingConn struct {
	grpc.ClientConnInterface
	log *methodLog
}

func (c *countingConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := c.log.called(method, args); err != nil {
		return err
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// orderedConn gives the calls on volumes that have none an order, as a session does with
// its journal's numbers. A test of the numbers has a session of its own (harness.withSession).
type orderedConn struct {
	grpc.ClientConnInterface
}

var lastOrder atomic.Uint64

func (c *orderedConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if r, ok := args.(interface{ GetOrder() uint64 }); ok && r.GetOrder() == 0 {
		args = ordered(args, lastOrder.Add(1))
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// apiserver makes the reconciler's uncached reads see objs, while its cache
// keeps the objects newHarness was given: a cache that lags.
func (h *harness) apiserver(t *testing.T, objs ...client.Object) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h.r.reader = crfake.NewClientBuilder().WithScheme(scheme).WithObjects(withDisk(objs)...).WithInterceptorFuncs(interceptor.Funcs{Get: h.allocationView}).Build()
}

// finalizerApplied reports whether the last finalizer apply to the grant
// copy named name set the computelet's finalizer (want) or dropped it.
func (h *harness) finalizerApplied(name string) (applied, set bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, obj := range h.applied {
		if na, ok := obj.(*runtimeac.NetworkAttachmentApplyConfiguration); ok && na.Name != nil && *na.Name == name {
			applied, set = true, slices.Contains(na.Finalizers, runtimev1alpha1.FinalizerComputelet)
		}
	}
	return applied, set
}

func (h *harness) reconcile(t *testing.T) (ctrl.Result, error) {
	t.Helper()
	return h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "web"}})
}

// expectEmpty fails t unless the fake host holds nothing.
func (h *harness) expectEmpty(t *testing.T) {
	t.Helper()
	list, err := h.machineC.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(list.GetMachines()); n != 0 {
		t.Errorf("the host holds %d machines, want none", n)
	}
	if ids := h.network.AttachmentIDs(); len(ids) != 0 {
		t.Errorf("the host holds attachments %v, want none", ids)
	}
}

// goneOn answers every finalizer apply to an object of kind with err.
func goneOn(kind string, err error) func(runtime.ApplyConfiguration) error {
	return func(obj runtime.ApplyConfiguration) error {
		switch obj.(type) {
		case *runtimeac.MachineInstanceApplyConfiguration:
			if kind == "MachineInstance" {
				return err
			}
		case *runtimeac.NetworkAttachmentApplyConfiguration:
			if kind == "NetworkAttachment" {
				return err
			}
		case *runtimeac.VolumeAttachmentApplyConfiguration:
			if kind == "VolumeAttachment" {
				return err
			}
		}
		return nil
	}
}

func TestReconcileStopsWhenAFinalizerTargetIsGone(t *testing.T) {
	gone := map[string]error{
		"409": apierrors.NewConflict(schema.GroupResource{Group: runtimev1alpha1.GroupName, Resource: "x"}, "web", nil),
		"404": apierrors.NewNotFound(schema.GroupResource{Group: runtimev1alpha1.GroupName, Resource: "x"}, "web"),
	}
	for _, kind := range []string{"MachineInstance", "NetworkAttachment"} {
		for code, err := range gone {
			t.Run(kind+"/"+code, func(t *testing.T) {
				h := newHarness(t, boundInstance(), boundGrant())
				h.applyErr = goneOn(kind, err)

				res, rerr := h.reconcile(t)
				if rerr != nil {
					t.Fatalf("reconcile: %v, want no error", rerr)
				}
				if res != (ctrl.Result{}) {
					t.Errorf("reconcile requeued %+v, want nothing", res)
				}
				h.expectEmpty(t)
			})
		}
	}
}

// acquire makes the fake host hold what realize acquires for boundInstance:
// the attachment of web.eth0, its disk staged, and the machine with both.
func (h *harness) acquire(t *testing.T) {
	t.Helper()
	h.create(t, h.itsDisk(t, boundInstance())...)
}

// itsDisk stages the disk of inst, and returns it for its machine.
func (h *harness) itsDisk(t *testing.T, inst *runtimev1alpha1.MachineInstance) []*machinev1alpha1.Volume {
	t.Helper()
	staged := h.staged(t, inst, volumeGrant(itsDisk, connected, boundTo(inst)))
	return []*machinev1alpha1.Volume{{Name: itsDisk, BootOrder: BootOrder, Device: staged[0]}}
}

// create makes the fake host hold web.eth0 and boundInstance's machine with volumes.
func (h *harness) create(t *testing.T, volumes ...*machinev1alpha1.Volume) {
	t.Helper()
	inst, na := boundInstance(), boundGrant()
	attach, err := AttachRequest(inst, "eth0", na, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP})
	if err != nil {
		t.Fatal(err)
	}
	attached, err := h.networkC.Attach(context.Background(), attach)
	if err != nil {
		t.Fatal(err)
	}
	create, err := CreateMachineRequest(inst, []*machinev1alpha1.Interface{Interface("eth0", attach.GetAttachmentId(), attached)}, volumes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.CreateMachine(context.Background(), create); err != nil {
		t.Fatal(err)
	}
}

func deleting(inst *runtimev1alpha1.MachineInstance) {
	inst.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	inst.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
}

func withFinalizer(na *runtimev1alpha1.NetworkAttachment) {
	na.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
}

func TestReleaseDetachesByTheUncachedGrantCopy(t *testing.T) {
	tests := []struct {
		name string
		// cached is what the cache holds of web.eth0 (nil: nothing yet);
		// uncached is what the apiserver holds.
		cached, uncached *runtimev1alpha1.NetworkAttachment
		wantDropped      bool
	}{{
		name:     "the cache lags the grant finalizer",
		cached:   boundGrant(),
		uncached: boundGrant(withFinalizer), wantDropped: true,
	}, {
		name:     "the cache lags the grant copy",
		uncached: boundGrant(withFinalizer), wantDropped: true,
	}, {
		name:     "the grant copy has an id but no finalizer",
		cached:   boundGrant(),
		uncached: boundGrant(),
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objs := []client.Object{boundInstance(deleting)}
			if tt.cached != nil {
				objs = append(objs, tt.cached)
			}
			h := newHarness(t, objs...)
			h.apiserver(t, boundInstance(deleting), tt.uncached)
			h.acquire(t)

			if _, err := h.reconcile(t); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			h.expectEmpty(t)
			applied, set := h.finalizerApplied("web.eth0")
			if applied != tt.wantDropped || set {
				t.Errorf("grant finalizer applied=%v set=%v, want it dropped=%v", applied, set, tt.wantDropped)
			}
		})
	}
}

func TestReleaseDetachesAHeldGrantCopyTheInstanceNoLongerNames(t *testing.T) {
	noInterfaces := func(inst *runtimev1alpha1.MachineInstance) { inst.Spec.Interfaces = nil }
	terminating := func(na *runtimev1alpha1.NetworkAttachment) {
		na.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	}
	other := boundGrant(withFinalizer, func(na *runtimev1alpha1.NetworkAttachment) {
		na.Name, na.UID, na.Spec.InstanceName = "db.eth0", "pool-db-eth0", "db"
		na.Labels, na.Spec.AssignmentRef.GrantUID = nil, "cn-db-eth0"
	})
	h := newHarness(t, boundInstance(deleting, noInterfaces))
	h.apiserver(t, boundInstance(deleting, noInterfaces), boundGrant(withFinalizer, terminating), other)
	h.acquire(t)

	if _, err := h.reconcile(t); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	h.expectEmpty(t)
	if applied, set := h.finalizerApplied("web.eth0"); !applied || set {
		t.Errorf("grant finalizer applied=%v set=%v, want it dropped", applied, set)
	}
	if applied, _ := h.finalizerApplied("db.eth0"); applied {
		t.Error("the finalizer of another instance's grant copy was applied")
	}
}

// hangingConn is a client connection whose calls, while hang is set, never
// reach the host: they block until their context is done, as a wedged
// endpoint's would. With only set, it is the calls of that method.
type hangingConn struct {
	grpc.ClientConnInterface
	hang atomic.Bool
	only string
}

func (c *hangingConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if c.hang.Load() && (c.only == "" || c.only == method) {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// TestEveryERICallHasADeadline: a call of the instance reconciler that hangs is given up.
// However often that happens, the MachineRuntime does not count as stalled: the call is
// about one VM. An answered one ends a stall, whichever call it is.
func TestEveryERICallHasADeadline(t *testing.T) {
	for _, method := range []string{attachMethod,
		machinev1alpha1.MachineRuntime_GetMachine_FullMethodName, machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName} {
		t.Run(path.Base(method), func(t *testing.T) {
			h := newHarness(t, boundInstance(), boundGrant())
			network := &hangingConn{ClientConnInterface: fake.Serve(t, h.network.Register), only: method}
			machines := &hangingConn{ClientConnInterface: h.machineConn, only: method}
			network.hang.Store(true)
			machines.hang.Store(true)
			h.r.servePlugins(map[string]pluginConn{"evpn": tapPlugin("evpn", network)})
			h.r.machines = machinev1alpha1.NewMachineRuntimeClient(machines)
			h.r.callTimeout = 100 * time.Millisecond

			for range DefaultRuntimeStallThreshold + 1 {
				done := make(chan error, 1)
				go func() {
					_, err := h.reconcile(t)
					done <- err
				}()
				select {
				case err := <-done:
					if status.Code(err) != codes.DeadlineExceeded {
						t.Fatalf("reconcile: %v, want DeadlineExceeded", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the hanging call held the reconcile for more than 5s")
				}
			}
			if err := h.r.eps.stalled(1); err != nil {
				t.Fatalf("calls about one VM count: %v", err)
			}

			network.hang.Store(false)
			machines.hang.Store(false)
			h.r.eps.listTimedOut()
			if err := h.r.eps.stalled(1); err == nil {
				t.Fatal("a list that timed out does not count")
			}
			if _, err := h.reconcile(t); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if err := h.r.eps.stalled(1); err != nil {
				t.Errorf("a call that was answered did not end the stall: %v", err)
			}
		})
	}
}

// volumeGrant is the volume grant copy web.<volume>, Ready for boundInstance
// and owned by it, labelled for testHost, held by the computelet's finalizer.
func volumeGrant(volume string, mutate ...func(*runtimev1alpha1.VolumeAttachment)) *runtimev1alpha1.VolumeAttachment {
	va := &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web." + volume, UID: types.UID("pool-web-" + volume),
			Labels: map[string]string{runtimev1alpha1.LabelHost: testHost,
				storagev1alpha1.LabelVolumeUID: "vu-" + volume},
			OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: "web", UID: "ci-web"}},
			Finalizers:      []string{runtimev1alpha1.FinalizerComputelet},
		},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{
			VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "web-" + volume}, InstanceName: "web", InstanceUID: "ci-web", Volume: volume,
			Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e0", UID: "a-web", GrantUID: types.UID("cv-web-" + volume)},
		},
		Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Conditions: handedOver(),
			HostBinding:   &runtimev1alpha1.HostBinding{Revision: 1, HostRef: runtimev1alpha1.HostReference{Name: testHost, UID: testHostUID, Generation: testGeneration}, InstanceUID: "ci-web", MachineEpoch: 1},
			Authorization: &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: runtimev1alpha1.HostReference{Name: testHost, UID: testHostUID, Generation: testGeneration}, Credential: []byte("credential-of-web-" + volume)}},
	}
	for _, m := range mutate {
		m(va)
	}
	return va
}

// withVolumes makes boundInstance name the given volumes, in order, each a
// grant of the copy web.<volume>.
func withVolumes(volumes ...string) func(*runtimev1alpha1.MachineInstance) {
	return func(inst *runtimev1alpha1.MachineInstance) {
		inst.Spec.Volumes = nil
		for _, v := range volumes {
			inst.Spec.Volumes = append(inst.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: v, AttachmentName: "web." + v})
		}
	}
}

// says makes the copy carry signed as its host's word at revision.
func says(t *testing.T, revision int64, signed *corev1alpha1.SignedStatement) func(*runtimev1alpha1.VolumeAttachment) {
	t.Helper()
	text, err := statement.Encode(signed)
	if err != nil {
		t.Fatal(err)
	}
	return func(va *runtimev1alpha1.VolumeAttachment) {
		if va.Annotations == nil {
			va.Annotations = map[string]string{}
		}
		va.Annotations[runtimev1alpha1.ReleaseStatementKey(revision)] = text
	}
}

func terminatingVolume(va *runtimev1alpha1.VolumeAttachment) {
	va.DeletionTimestamp = &metav1.Time{Time: time.Now()}
}

// running makes the fake host run boundInstance's machine with the given
// disks plugged, the first as its boot volume; without any, with its own.
func (h *harness) running(t *testing.T, disks ...string) {
	t.Helper()
	if len(disks) == 0 {
		h.acquire(t)
		return
	}
	h.create(t)
	ref, err := MachineRef(boundInstance())
	if err != nil {
		t.Fatal(err)
	}
	for i, d := range disks {
		vol := &machinev1alpha1.Volume{Name: d, Device: &corev1alpha1.VolumeDevice{
			Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: "/dev/fake/" + d},
		}}
		if i == 0 {
			vol.BootOrder = BootOrder
		}
		if _, err := h.machineC.AttachVolume(context.Background(), &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: vol}); err != nil {
			t.Fatal(err)
		}
	}
}

// plugged returns the disks the fake host's machine has plugged.
func (h *harness) plugged(t *testing.T) []string {
	t.Helper()
	ref, err := MachineRef(boundInstance())
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.machineC.GetMachine(context.Background(), &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, v := range got.GetMachine().GetVolumes() {
		names = append(names, v.GetName())
	}
	return names
}

// volumeFinalizerApplied is finalizerApplied for a volume grant copy.
func (h *harness) volumeFinalizerApplied(name string) (applied, set bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, obj := range h.applied {
		if va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok && va.Name != nil && *va.Name == name {
			applied, set = true, slices.Contains(va.Finalizers, runtimev1alpha1.FinalizerComputelet)
		}
	}
	return applied, set
}

// readyReason is the reason of the last Ready the reconciler applied.
func (h *harness) readyReason() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	reason := ""
	for _, obj := range h.applied {
		if inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && inst.Status != nil {
			for _, c := range inst.Status.Conditions {
				if *c.Type == runtimev1alpha1.ConditionReady {
					reason = *c.Reason
				}
			}
		}
	}
	return reason
}

// failingMachines is a MachineRuntime client whose DetachVolume and
// DeleteMachine fail with err, set per method.
type failingMachines struct {
	machinev1alpha1.MachineRuntimeClient
	detach, del error
}

func (f *failingMachines) DetachVolume(ctx context.Context, req *machinev1alpha1.DetachVolumeRequest, opts ...grpc.CallOption) (*machinev1alpha1.DetachVolumeResponse, error) {
	if f.detach != nil {
		return nil, f.detach
	}
	return f.MachineRuntimeClient.DetachVolume(ctx, req, opts...)
}

func (f *failingMachines) DeleteMachine(ctx context.Context, req *machinev1alpha1.DeleteMachineRequest, opts ...grpc.CallOption) (*machinev1alpha1.DeleteMachineResponse, error) {
	if f.del != nil {
		return nil, f.del
	}
	return f.MachineRuntimeClient.DeleteMachine(ctx, req, opts...)
}

func TestRemovedVolumeIsUnpluggedBeforeItsCopyIsLetGo(t *testing.T) {
	tests := []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		data *runtimev1alpha1.VolumeAttachment
	}{
		{"no longer named", boundInstance(withVolumes("root")), volumeGrant("data")},
		{"no longer named, its copy being deleted", boundInstance(withVolumes("root")), volumeGrant("data", terminatingVolume)},
		{"named, its copy being deleted, the machine to be off", boundInstance(withVolumes("root", "data"), powered(runtimev1alpha1.PowerOff)),
			volumeGrant("data", terminatingVolume)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, tt.inst, boundGrant(withFinalizer), volumeGrant("root"), tt.data)
			h.running(t, "root", "data")

			if _, err := h.reconcile(t); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if got := h.plugged(t); !slices.Equal(got, []string{"root"}) {
				t.Errorf("the machine has %v plugged, want only root", got)
			}
			if applied, set := h.volumeFinalizerApplied("web.data"); !applied || set {
				t.Errorf("data's finalizer applied=%v set=%v, want it dropped", applied, set)
			}
			if applied, _ := h.volumeFinalizerApplied("web.root"); applied {
				t.Error("the finalizer of the boot volume's copy was applied")
			}
		})
	}
}

// A guest that runs keeps a disk its instance names, though the grant copy is
// being deleted: with one disk gone, what it goes on writing to the others is
// no longer the state of one moment.
func TestARunningGuestKeepsTheDiskItsInstanceNames(t *testing.T) {
	for name, state := range map[string]func(*harness, *testing.T){
		"running": func(*harness, *testing.T) {},
		"off, though it is to run": func(h *harness, t *testing.T) {
			h.r.machines = machinesIn{h.r.machines, machinev1alpha1.MachineState_MACHINE_STATE_STOPPED}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, boundInstance(withVolumes("root", "data")), boundGrant(withFinalizer), volumeGrant("root"), volumeGrant("data", terminatingVolume))
			h.running(t, "root", "data")
			state(h, t)

			res, err := h.reconcile(t)
			if err != nil || res.RequeueAfter <= 0 {
				t.Fatalf("reconcile = %+v, %v, want a requeue", res, err)
			}
			if n := h.calls.count(detachVolume); n != 0 {
				t.Errorf("%d DetachVolume calls", n)
			}
			if applied, _ := h.volumeFinalizerApplied("web.data"); applied {
				t.Error("data's copy was let go while the guest has the disk")
			}
			if got := h.readyReason(); got != runtimev1alpha1.ReasonWaitingForGrants {
				t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonWaitingForGrants)
			}
		})
	}
}

// machinesIn is a MachineRuntime that shows its machines in state, whatever
// their power: a runtime that is starting or stopping them.
type machinesIn struct {
	machinev1alpha1.MachineRuntimeClient
	state machinev1alpha1.MachineState
}

func (c machinesIn) GetMachine(ctx context.Context, req *machinev1alpha1.GetMachineRequest, opts ...grpc.CallOption) (*machinev1alpha1.GetMachineResponse, error) {
	got, err := c.MachineRuntimeClient.GetMachine(ctx, req, opts...)
	if m := got.GetMachine(); m != nil {
		m.State = c.state
	}
	return got, err
}

func (c machinesIn) CreateMachine(ctx context.Context, req *machinev1alpha1.CreateMachineRequest, opts ...grpc.CallOption) (*machinev1alpha1.CreateMachineResponse, error) {
	got, err := c.MachineRuntimeClient.CreateMachine(ctx, req, opts...)
	if m := got.GetMachine(); m != nil {
		m.State = c.state
	}
	return got, err
}

// An instance says at its generation what was seen at it, also while a grant
// keeps the pass from going on: central takes a volume only from a guest that
// runs.
func TestTheStateIsThatOfThisPassWhateverHoldsItUp(t *testing.T) {
	shown := func(state runtimev1alpha1.InstanceState, p runtimev1alpha1.Power) *runtimev1alpha1.MachineInstance {
		return boundInstance(withVolumes("root", "data"), powered(p), func(inst *runtimev1alpha1.MachineInstance) { inst.Status.State = state })
	}
	running, stoppedState := runtimev1alpha1.InstanceStateRunning, runtimev1alpha1.InstanceStateStopped
	for name, tt := range map[string]struct {
		inst    *runtimev1alpha1.MachineInstance
		machine func(*harness, *testing.T)
		want    runtimev1alpha1.InstanceState
	}{
		"off since, and to run again": {shown(running, runtimev1alpha1.PowerOn),
			func(h *harness, t *testing.T) { h.running(t, "root"); h.power(t, machinev1alpha1.Power_POWER_OFF) }, stoppedState},
		"gone, and to run":    {shown(running, runtimev1alpha1.PowerOn), func(*harness, *testing.T) {}, runtimev1alpha1.InstanceStatePending},
		"gone, and to be off": {shown(running, runtimev1alpha1.PowerOff), func(*harness, *testing.T) {}, stoppedState},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, tt.inst, boundGrant(withFinalizer), volumeGrant("root"))
			tt.machine(h, t)
			h.reconcileOK(t)
			if got := h.lastState(); got != tt.want {
				t.Errorf("state %q, want %s", got, tt.want)
			}
			if got := h.readyReason(); got != runtimev1alpha1.ReasonWaitingForGrants {
				t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonWaitingForGrants)
			}
		})
	}
}

// Power off waits for no grant, no plugin and no unplug.
func TestPowerOffWaitsForNothing(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "injected")
	notReady := func(va *runtimev1alpha1.VolumeAttachment) { va.Status.Phase = runtimev1alpha1.GrantPhasePending }
	tests := []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		vols []*runtimev1alpha1.VolumeAttachment
		fail string
	}{
		{name: "a grant is not Ready", inst: boundInstance(withVolumes("root", "data")), vols: []*runtimev1alpha1.VolumeAttachment{volumeGrant("root"), volumeGrant("data", notReady)}},
		{name: "a grant is missing", inst: boundInstance(withVolumes("root", "data")), vols: []*runtimev1alpha1.VolumeAttachment{volumeGrant("root")}},
		{name: "the boot volume's grant is being deleted", inst: boundInstance(withVolumes("root")), vols: []*runtimev1alpha1.VolumeAttachment{volumeGrant("root", terminatingVolume)}},
		{name: "a removed volume cannot be unplugged", inst: boundInstance(withVolumes("root")), vols: []*runtimev1alpha1.VolumeAttachment{volumeGrant("root"), volumeGrant("data")}, fail: detachVolume},
		{name: "an interface cannot be attached", inst: boundInstance(withVolumes("root")), vols: []*runtimev1alpha1.VolumeAttachment{volumeGrant("root")}, fail: networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.inst.Spec.Power = runtimev1alpha1.PowerOff
			objs := []client.Object{tt.inst, boundGrant(withFinalizer)}
			for _, va := range tt.vols {
				objs = append(objs, va)
			}
			h := newHarness(t, objs...)
			h.running(t, "root", "data")
			if tt.fail == detachVolume {
				h.r.machines = &failingMachines{MachineRuntimeClient: h.r.machines, detach: unavailable}
			} else if tt.fail != "" {
				h.calls.failWith(tt.fail, unavailable)
			}

			// What fails after it fails the pass, not the stop.
			_, _ = h.reconcile(t)
			if n := h.calls.count(updatePower); n != 1 {
				t.Errorf("%d UpdatePower calls, want one", n)
			}
			if got := h.lastState(); got != runtimev1alpha1.InstanceStateStopped {
				t.Errorf("state %q, want Stopped", got)
			}
		})
	}
}

// A volume that came while the machine was off, or that the guest ran without,
// is plugged before the guest starts, whatever answer was lost.
func TestAMachineIsPoweredOnWithEveryVolumeItsInstanceNames(t *testing.T) {
	attachVolume := machinev1alpha1.MachineRuntime_AttachVolume_FullMethodName
	off := func(t *testing.T, data ...func(*runtimev1alpha1.VolumeAttachment)) *harness {
		h := newHarness(t, boundInstance(withVolumes("root", "data")), boundGrant(withFinalizer), volumeGrant("root", connected), volumeGrant("data", append(data, connected)...))
		h.running(t, "root")
		h.power(t, machinev1alpha1.Power_POWER_OFF)
		return h
	}

	t.Run("the answer of AttachVolume is lost", func(t *testing.T) {
		h := off(t)
		h.r.machines = &answerLost{MachineRuntimeClient: h.r.machines}
		if _, err := h.reconcile(t); err == nil {
			t.Fatal("the pass succeeded without the answer of AttachVolume")
		}
		if n := h.calls.count(updatePower); n != 0 {
			t.Fatal("the machine was powered on without the answer")
		}
		h.reconcileOK(t)
		if got := h.plugged(t); !slices.Equal(got, []string{"data", "root"}) {
			t.Fatalf("the machine has %v plugged, want data and root", got)
		}
		methods := h.calls.methods()
		if on := slices.Index(methods, updatePower); on < 0 || on < slices.Index(methods, attachVolume) {
			t.Fatalf("calls %v, want AttachVolume before UpdatePower", methods)
		}
		if got := h.readyReason(); got != runtimev1alpha1.ReasonReady {
			t.Fatalf("Ready reason %q", got)
		}
	})

	t.Run("the grant is not Ready", func(t *testing.T) {
		h := off(t, func(va *runtimev1alpha1.VolumeAttachment) { va.Status.Phase = runtimev1alpha1.GrantPhasePending })
		h.reconcileOK(t)
		if h.calls.count(updatePower) != 0 || h.readyReason() != runtimev1alpha1.ReasonWaitingForGrants || !strings.Contains(h.readyMessage(), "volume data") {
			t.Fatalf("%d UpdatePower calls, Ready %s %q; want none, and the volume it waits for", h.calls.count(updatePower), h.readyReason(), h.readyMessage())
		}
	})

	t.Run("the machine is still being stopped", func(t *testing.T) {
		h := off(t)
		h.r.machines = machinesIn{h.r.machines, machinev1alpha1.MachineState_MACHINE_STATE_RUNNING}
		h.reconcileOK(t)
		if h.calls.count(updatePower)+h.calls.count(attachVolume) != 0 || h.readyReason() != runtimev1alpha1.ReasonPending {
			t.Fatalf("calls %v, Ready %s; want the machine left alone", h.calls.methods(), h.readyReason())
		}
	})
}

// answerLost is a MachineRuntime whose first answer to AttachVolume is lost.
type answerLost struct {
	machinev1alpha1.MachineRuntimeClient
	lost bool
}

func (c *answerLost) AttachVolume(ctx context.Context, req *machinev1alpha1.AttachVolumeRequest, opts ...grpc.CallOption) (*machinev1alpha1.AttachVolumeResponse, error) {
	got, err := c.MachineRuntimeClient.AttachVolume(ctx, req, opts...)
	if !c.lost {
		c.lost = true
		return nil, status.Error(codes.Unavailable, "the answer was lost")
	}
	return got, err
}

// What the host says a start waits for is shown on the instance, and only there:
// a guest that runs stays Ready while a call fails.
func TestAStartThatHasToWaitSaysWhy(t *testing.T) {
	busy := status.Error(codes.Unavailable, "disk data has 4 requests outstanding from before, which its storage has not answered")
	for _, method := range []string{createMachine, updatePower, machinev1alpha1.MachineRuntime_AttachVolume_FullMethodName} {
		h := newHarness(t, boundInstance(withVolumes("root", "data")), boundGrant(withFinalizer), volumeGrant("root", connected), volumeGrant("data", connected))
		if method != createMachine {
			h.running(t, "root")
			h.power(t, machinev1alpha1.Power_POWER_OFF)
		}
		h.calls.failWith(method, busy)
		if _, err := h.reconcile(t); status.Code(err) != codes.Unavailable {
			t.Errorf("%s: reconcile: %v, want it retried", method, err)
		}
		if h.readyReason() != runtimev1alpha1.ReasonPending || !strings.Contains(h.readyMessage(), "disk data has 4 requests outstanding") {
			t.Errorf("%s: Ready %s %q", method, h.readyReason(), h.readyMessage())
		}
	}

	h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
	h.running(t, "root")
	h.reconcileOK(t)
	h.calls.failWith(createMachine, busy)
	if _, err := h.reconcile(t); status.Code(err) != codes.Unavailable {
		t.Errorf("reconcile: %v, want it retried", err)
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonReady {
		t.Errorf("a running guest: Ready %s %q", got, h.readyMessage())
	}
}

// A machine that cannot be read keeps nothing from being let go that does not
// depend on it, and its instance does not say anew what nobody saw.
func TestAnUnreadableMachineDoesNotKeepARemovedInterface(t *testing.T) {
	getMachine := machinev1alpha1.MachineRuntime_GetMachine_FullMethodName
	for _, unread := range []error{status.Error(codes.Unavailable, "down"), eristatus.Conflict("busy")} {
		h := newHarness(t, boundInstance(), boundGrant(withFinalizer))
		h.running(t)
		h.reconcileOK(t)
		want := h.readyReason()
		if err := h.r.Delete(context.Background(), boundGrant()); err != nil {
			t.Fatal(err)
		}
		h.setInstance(t, boundInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Interfaces = nil }))
		h.calls.failWith(getMachine, unread)
		h.r.now = func() time.Time { return time.Now().Add(2 * ejectTime) }

		if _, err := h.reconcile(t); err == nil {
			t.Errorf("%v: the pass succeeded", unread)
		}
		if n := h.calls.count(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName); n != 1 {
			t.Errorf("%v: %d Detach calls, want the removed interface let go", unread, n)
		}
		if got := h.readyReason(); got != want {
			t.Errorf("%v: Ready reason %q, want it left at %q", unread, got, want)
		}
	}
}

// The guest's memory goes on only with the disks it knows, no more and no
// fewer, and of a name only the attachment it has.
func TestDisksDiffer(t *testing.T) {
	disk := func(name, attachment string) *machinev1alpha1.Volume {
		return &machinev1alpha1.Volume{Name: name, AttachmentId: attachment}
	}
	root, data := disk("root", "r1"), disk("data", "d1")
	for name, tt := range map[string]struct {
		named, has []*machinev1alpha1.Volume
		differ     string
	}{
		"the same":                       {named: []*machinev1alpha1.Volume{root, data}, has: []*machinev1alpha1.Volume{data, root}},
		"none":                           {},
		"one fewer":                      {[]*machinev1alpha1.Volume{root, data}, []*machinev1alpha1.Volume{root}, "has the disks [root (r1)], and its target would have [data (d1) root (r1)]"},
		"one more":                       {[]*machinev1alpha1.Volume{root}, []*machinev1alpha1.Volume{root, data}, "has the disks [data (d1) root (r1)], and"},
		"another name":                   {[]*machinev1alpha1.Volume{root, disk("logs", "d1")}, []*machinev1alpha1.Volume{root, data}, "would have [logs (d1) root (r1)]"},
		"another attachment":             {[]*machinev1alpha1.Volume{root, disk("data", "d2")}, []*machinev1alpha1.Volume{root, data}, "has the disks [data (d1) root (r1)], and its target would have [data (d2) root (r1)]"},
		"the target names no attachment": {[]*machinev1alpha1.Volume{root, disk("data", "")}, []*machinev1alpha1.Volume{root, data}, "would have [data root (r1)]"},
		"an attachment it does not say":  {named: []*machinev1alpha1.Volume{root, data}, has: []*machinev1alpha1.Volume{disk("root", ""), data}},
	} {
		if got := disksDiffer(tt.named, &machinev1alpha1.Machine{Volumes: tt.has}); (got != "") != (tt.differ != "") || !strings.Contains(got, tt.differ) {
			t.Errorf("%s: %q, want %q", name, got, tt.differ)
		}
	}
}

// Nothing is plugged into a guest that runs if its runtime does not promise that the call may
// be repeated. The guest says what it lacks, and does not migrate live: its target would have
// a disk that its memory does not know.
func TestAGuestThatLacksADiskSaysSoAndDoesNotMigrateLive(t *testing.T) {
	h := newHarness(t, boundInstance(withVolumes("root", "data")), boundGrant(withFinalizer), volumeGrant("root", connected), volumeGrant("data", connected))
	h.running(t, "root")
	h.machines.SetCapability(capability.SafeRetry, "CreateMachine,UpdatePower")
	h.withSession(t)
	h.reconcileOK(t)
	if n := h.calls.count(machinev1alpha1.MachineRuntime_AttachVolume_FullMethodName); n != 0 {
		t.Errorf("%d AttachVolume calls", n)
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonVolumeNotPlugged || !strings.Contains(h.readyMessage(), "volume data, which arrives with the next power cycle") {
		t.Errorf("Ready %s %q", got, h.readyMessage())
	}

	h.setInstance(t, boundInstance(withVolumes("root", "data"), migratingTo(testEndpoint)))
	h.reconcileOK(t)
	if n := h.calls.count(migrateMethod); n != 0 {
		t.Errorf("%d Migrate calls", n)
	}
	report, _ := h.migrationReport()
	if report == nil || *report.Phase != runtimev1alpha1.InstanceMigrationFailed || report.Durable == nil || !*report.Durable || report.TransferStarted != nil ||
		!strings.Contains(*report.Message, "its guest does not have volume data yet") {
		t.Errorf("migration report %+v, want it refused for good, before any transfer", report)
	}
}

func TestRemovedVolumeStaysHeldWhileItCannotBeUnplugged(t *testing.T) {
	h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected), volumeGrant("data", connected))
	h.running(t, "root", "data")
	failing := &failingMachines{MachineRuntimeClient: h.machineC, detach: status.Error(codes.Unavailable, "the hypervisor is busy")}
	h.r.machines = failing

	res, err := h.reconcile(t)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Errorf("reconcile = %+v, want a requeue", res)
	}
	if applied, _ := h.volumeFinalizerApplied("web.data"); applied {
		t.Error("data's finalizer was dropped although its disk is still plugged")
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonVolumeDetachFailed {
		t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonVolumeDetachFailed)
	}
	if got := h.plugged(t); !slices.Equal(got, []string{"data", "root"}) {
		t.Errorf("the machine has %v plugged, want data and root", got)
	}

	// Letting the unplug through releases the copy.
	failing.detach = nil
	if _, err := h.reconcile(t); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if applied, set := h.volumeFinalizerApplied("web.data"); !applied || set {
		t.Errorf("data's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}

func TestBootVolumeIsNeverUnplugged(t *testing.T) {
	tests := []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		root *runtimev1alpha1.VolumeAttachment
	}{
		{"its copy being deleted", boundInstance(withVolumes("root", "data")), volumeGrant("root", terminatingVolume)},
		{"no longer named", boundInstance(withVolumes("data")), volumeGrant("root")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, tt.inst, boundGrant(withFinalizer), tt.root, volumeGrant("data"))
			h.running(t, "root", "data")

			res, err := h.reconcile(t)
			if err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if res.RequeueAfter <= 0 {
				t.Errorf("reconcile = %+v, want a requeue", res)
			}
			if got := h.plugged(t); !slices.Equal(got, []string{"data", "root"}) {
				t.Errorf("the machine has %v plugged, want the boot volume kept", got)
			}
			if applied, _ := h.volumeFinalizerApplied("web.root"); applied {
				t.Error("the boot volume's copy was let go while the machine runs")
			}
			if got := h.readyReason(); got != runtimev1alpha1.ReasonBootVolumeInUse {
				t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonBootVolumeInUse)
			}
		})
	}
}

func TestReleaseLetsVolumeCopiesGoOnlyOnceTheMachineIsDeleted(t *testing.T) {
	inst := boundInstance(deleting, withVolumes("root"))
	h := newHarness(t, inst, volumeGrant("root"))
	h.apiserver(t, inst, boundGrant(withFinalizer), volumeGrant("root"), volumeGrant("data"))
	h.running(t, "root", "data")
	failing := &failingMachines{MachineRuntimeClient: h.machineC, del: status.Error(codes.Unavailable, "the hypervisor is busy")}
	h.r.machines = failing

	if _, err := h.reconcile(t); err == nil {
		t.Fatal("reconcile succeeded although DeleteMachine failed")
	}
	for _, name := range []string{"web.root", "web.data"} {
		if applied, _ := h.volumeFinalizerApplied(name); applied {
			t.Errorf("%s was let go before the machine was deleted", name)
		}
	}

	failing.del = nil
	if _, err := h.reconcile(t); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	h.expectEmpty(t)
	for _, name := range []string{"web.root", "web.data"} {
		if applied, set := h.volumeFinalizerApplied(name); !applied || set {
			t.Errorf("%s finalizer applied=%v set=%v, want it dropped", name, applied, set)
		}
	}
}

func TestReleaseListsOnlyItsHostsGrantCopies(t *testing.T) {
	inst := boundInstance(deleting, func(inst *runtimev1alpha1.MachineInstance) { inst.Spec.Interfaces = nil })
	elsewhere := map[string]string{runtimev1alpha1.LabelHost: "host-b"}
	na := boundGrant(withFinalizer, func(na *runtimev1alpha1.NetworkAttachment) {
		na.Name, na.UID, na.Spec.Interface, na.Labels = "web.eth1", "pool-web-eth1", "eth1", elsewhere
	})
	va := volumeGrant("data", func(va *runtimev1alpha1.VolumeAttachment) { va.Labels = elsewhere })
	h := newHarness(t, inst)
	h.apiserver(t, inst, na, va)
	h.acquire(t)

	if _, err := h.reconcile(t); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if applied, _ := h.finalizerApplied("web.eth1"); applied {
		t.Error("released a network grant copy labelled for another host (cell-apiserver spec §6)")
	}
	if applied, _ := h.volumeFinalizerApplied("web.data"); applied {
		t.Error("released a volume grant copy labelled for another host (cell-apiserver spec §6)")
	}
}

// tapPlugin is the network plugin name on conn, through which the host
// realizes TAP devices.
func tapPlugin(name string, conn grpc.ClientConnInterface) pluginConn {
	return pluginConn{name: name, endpoint: name, ready: true, kinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
		client: networkpluginv1alpha1.NewNetworkPluginClient(conn)}
}

// servePlugins makes the host serve plugins, and only them, as a beat whose
// check passed would.
func (r *instanceReconciler) servePlugins(plugins map[string]pluginConn) {
	r.eps.set(true, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}, plugins, r.eps.volumes)
}

// testHostUID is testHost's current incarnation.
const testHostUID = "host-uid"

// generated is testHost under generation x, which every instance of these tests
// is bound under.
func generated() *runtimev1alpha1.Host {
	return &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: testHost, UID: testHostUID},
		Status: runtimev1alpha1.HostStatus{HostGeneration: &runtimev1alpha1.HostGeneration{Name: testGeneration, BootID: "boot-1"}}}
}

// allocationView answers the reconciler's reads of testHost and its
// HostAllocation, which the fake client does not hold: the Host at
// testHostUID, and a cleared record of that incarnation with an entry for
// every instance c holds, as it is, each interface on its grant copy's
// plugin, then changed by h.allocation. Every other read goes to c.
func (h *harness) allocationView(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch o := obj.(type) {
	case *runtimev1alpha1.Host:
		if key.Name != testHost {
			break
		}
		*o = *generated()
		h.mu.Lock()
		view := h.hostView
		h.mu.Unlock()
		if view != nil {
			view(o)
		}
		return nil
	case *runtimev1alpha1.HostAllocation:
		if key.Name != testHost {
			break
		}
		rec := runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: testHost}, Spec: runtimev1alpha1.HostAllocationSpec{HostUID: testHostUID}}
		insts := &runtimev1alpha1.MachineInstanceList{}
		if err := c.List(ctx, insts); err != nil {
			return err
		}
		for _, inst := range insts.Items {
			e := runtimev1alpha1.AllocationEntry{InstanceUID: inst.UID, Epoch: inst.Spec.Epoch, MachineUID: types.UID(inst.Labels[runtimev1alpha1.LabelMachineUID]),
				Resources: inst.Spec.Class.Resources.DeepCopy(), State: runtimev1alpha1.AllocationBound}
			for _, iface := range inst.Spec.Interfaces {
				na := &runtimev1alpha1.NetworkAttachment{}
				if err := c.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na); err == nil {
					e.Interfaces = append(e.Interfaces, runtimev1alpha1.AllocationInterface{Name: iface.Name, Plugin: na.Spec.PluginName()})
				}
			}
			rec.Spec.Entries = append(rec.Spec.Entries, e)
		}
		h.mu.Lock()
		change, read := h.allocation, h.allocationRead
		h.mu.Unlock()
		if read != nil {
			read()
		}
		if change != nil {
			change(&rec)
		}
		*o = rec
		return nil
	}
	return c.Get(ctx, key, obj, opts...)
}

// handedOver is a grant copy's Ready condition once its provider took it
// as an active holder's (see handoffPending).
func handedOver() []metav1.Condition {
	return []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady}}
}

// volumePatch is patch raw of the volume grant copy va as an apply: its
// finalizer stays if the patch does not remove it, and its annotations are those
// the patch adds; one it removes is "".
func volumePatch(raw []byte, va *runtimev1alpha1.VolumeAttachment) *runtimeac.VolumeAttachmentApplyConfiguration {
	var ops []struct {
		Op, Path string
		Value    json.RawMessage
	}
	if err := json.Unmarshal(raw, &ops); err != nil {
		panic(err)
	}
	ac := runtimeac.VolumeAttachment(va.Name, va.Namespace)
	drops := false
	for _, op := range ops {
		key, one := strings.CutPrefix(op.Path, "/metadata/annotations/")
		key = strings.ReplaceAll(key, "~1", "/")
		switch {
		case op.Op == "remove" && strings.HasPrefix(op.Path, "/metadata/finalizers/"):
			drops = true
		case op.Op == "remove" && one:
			ac.WithAnnotations(map[string]string{key: ""})
		case op.Op == "add":
			added := map[string]string{}
			if one {
				var value string
				if err := json.Unmarshal(op.Value, &value); err != nil {
					panic(err)
				}
				added[key] = value
			} else if err := json.Unmarshal(op.Value, &added); err != nil {
				panic(err)
			}
			ac.WithAnnotations(added)
		}
	}
	if !drops {
		ac.WithFinalizers(runtimev1alpha1.FinalizerComputelet)
	}
	return ac
}

// said is what the host said of the volume grant copy name about binding
// revision, in the last patch of it, or nil; dropped, whether that patch dropped
// its finalizer.
func (h *harness) said(t *testing.T, name string, revision int64) (st *corev1alpha1.ReleaseStatement, dropped bool) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, obj := range h.applied {
		va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration)
		if !ok || va.Name == nil || *va.Name != name {
			continue
		}
		st, dropped = nil, !slices.Contains(va.Finalizers, runtimev1alpha1.FinalizerComputelet)
		if text := va.Annotations[runtimev1alpha1.ReleaseStatementKey(revision)]; text != "" {
			signed, err := statement.Decode(text)
			if err != nil {
				t.Fatal(err)
			}
			st = &corev1alpha1.ReleaseStatement{}
			if err := proto.Unmarshal(signed.GetStatement(), st); err != nil {
				t.Fatal(err)
			}
		}
	}
	return st, dropped
}
