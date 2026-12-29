// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// betweenCells is the volume of a Machine that moves live between cells, and has no
// interface: central's side of the library, and one for each cell, on one backend.
// The objects of central are in namespace ns, those of a cell in one of its name.
//
// Assignment n has the epochs from 10n+1 on. Its base grant is gn, and the one grant
// that its cell makes has the next epoch.
type betweenCells struct {
	client.Client
	t       *testing.T
	backend *fake.VolumeRuntime
	calls   *countingConn
	central *grantReconciler
	fences  *fenceReconciler
	cells   map[string]*grantReconciler
}

func newBetweenCells(t *testing.T) *betweenCells {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, storagev1alpha1.AddToScheme, runtimev1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	vol, class := placedVolume(), standardClass()
	vol.Status.Phase, class.Spec.LiveMigration = storagev1alpha1.VolumePhaseAvailable, true
	capabilities := []string{storagev1alpha1.VolumePoolCapabilityWriterHandoff}
	pool := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: testPool}, Status: storagev1alpha1.VolumePoolStatus{Capabilities: capabilities}}
	b := &betweenCells{t: t, backend: fake.NewVolumeRuntime(), cells: map[string]*grantReconciler{},
		Client: crfake.NewClientBuilder().WithScheme(scheme).WithObjects(vol, class, pool).
			WithIndex(&runtimev1alpha1.VolumeAttachment{}, index.VolumeUID.Name, index.VolumeUID.Of).
			WithIndex(&runtimev1alpha1.VolumeAttachment{}, index.InstanceName.Name, index.InstanceName.Of).
			WithStatusSubresource(&runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.Fence{}).
			WithInterceptorFuncs(interceptor.Funcs{
				Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
					return storeApply(ctx, c, obj)
				},
				SubResourceApply: func(ctx context.Context, c client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
					return storeApply(ctx, c, obj)
				},
			}).Build()}
	b.calls = &countingConn{ClientConnInterface: fake.Serve(t, b.backend.Register)}
	eps := &endpoints{}
	eps.record(true, capabilities)
	side := grantReconciler{
		Client: b, reader: b, pool: testPool, resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout, handoverDeadline: DefaultHandoverDeadline,
		eps: eps, volumes: volumeruntimev1alpha1.NewVolumeRuntimeClient(b.calls),
	}
	b.central = &side
	b.fences = &fenceReconciler{Client: b, pool: testPool, resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout, eps: eps, volumes: side.volumes}
	for i, name := range []string{"cell-a", "cell-b"} {
		cell := providercell.Cell{Name: name, UID: types.UID(name + "-uid"), HostRanges: []netip.Prefix{netip.MustParsePrefix(fmt.Sprintf("192.0.2.%d/28", 16*i))}}
		b.cells[name] = &grantReconciler{
			refresh: DefaultGrantRefreshInterval,
			Client:  b, reader: b, pool: testPool, resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout, handoverDeadline: DefaultHandoverDeadline,
			eps: eps, inCell: true, volumes: volumeruntimev1alpha1.NewVolumeRuntimeClient(cellconn.Conn(cell, b.calls)),
		}
	}
	if _, err := side.volumes.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	return b
}

// storeApply stores what the library applies: a finalizer, or the whole of its status, if
// the object is still as the library read it. The fake client knows no schema of these
// types, and would empty their other fields.
func storeApply(ctx context.Context, c client.Client, obj runtime.ApplyConfiguration) error {
	convert := func(from, to any) error {
		raw, err := json.Marshal(from)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, to)
	}
	switch o := obj.(type) {
	case *runtimeac.VolumeAttachmentApplyConfiguration:
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: *o.Namespace, Name: *o.Name}, va); err != nil {
			return err
		}
		if o.ResourceVersion != nil && *o.ResourceVersion != va.ResourceVersion {
			return errChanged
		}
		defer func() { o.ResourceVersion = &va.ResourceVersion }()
		if o.Status == nil {
			va.Finalizers = append(va.Finalizers, o.Finalizers...)
			return c.Update(ctx, va)
		}
		// The binding is the cell's, not the provider's.
		bound := va.Status.HostBinding
		va.Status = runtimev1alpha1.VolumeAttachmentStatus{}
		if err := convert(o.Status, &va.Status); err != nil {
			return err
		}
		va.Status.HostBinding = bound
		return c.Status().Update(ctx, va)
	case *runtimeac.FenceApplyConfiguration:
		f := &runtimev1alpha1.Fence{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: *o.Namespace, Name: *o.Name}, f); err != nil {
			return err
		}
		if err := convert(o.Status, &f.Status); err != nil {
			return err
		}
		return c.Status().Update(ctx, f)
	}
	return fmt.Errorf("an apply of %T", obj)
}

func (b *betweenCells) ok(err error) {
	b.t.Helper()
	if err != nil {
		b.t.Fatal(err)
	}
}

// pass is one pass of r over obj, which is read again if it is still there.
func (b *betweenCells) pass(r reconcile.Reconciler, obj client.Object) {
	b.t.Helper()
	key := client.ObjectKeyFromObject(obj)
	if _, err := r.Reconcile(b.t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		b.t.Fatalf("the pass over %s: %v", key, err)
	}
	b.ok(client.IgnoreNotFound(b.Get(b.t.Context(), key, obj)))
}

// expect checks a grant's Ready condition.
func (b *betweenCells) expect(va *runtimev1alpha1.VolumeAttachment, reason, when string) {
	b.t.Helper()
	if c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue || c.Reason != reason {
		b.t.Fatalf("%s: grant %s is %+v, want Ready with %s", when, va.Name, c, reason)
	}
}

// assign has central give the epochs of assignment n to cell, prepared beside those of
// assignment from unless that is 0.
func (b *betweenCells) assign(n int64, cell string, from int64) *runtimev1alpha1.VolumeAttachment {
	b.t.Helper()
	va := placedGrant()
	va.Name, va.UID, va.Spec.InstanceUID = fmt.Sprintf("g%d", n), types.UID(fmt.Sprintf("g%d", n)), types.UID(fmt.Sprintf("a%d", n))
	va.Spec.Epoch, va.Spec.CellRef = 10*n+1, &runtimev1alpha1.CellObjectReference{Name: cell, UID: types.UID(cell + "-uid")}
	va.Spec.Delegation = &runtimev1alpha1.EpochDelegation{UpToEpoch: 10*n + 10}
	if from != 0 {
		va.Spec.Delegation.From = &runtimev1alpha1.DelegationSource{AssignmentUID: types.UID(fmt.Sprintf("a%d", from)), GrantUID: types.UID(fmt.Sprintf("g%d", from))}
	}
	b.ok(b.Create(b.t.Context(), va))
	b.pass(b.central, va)
	b.expect(va, runtimev1alpha1.ReasonReady, "the backend was asked for the delegation")
	return va
}

// run has the cell of base make its grant for host, which connects a client of that name.
func (b *betweenCells) run(base *runtimev1alpha1.VolumeAttachment, host, address string) *runtimev1alpha1.VolumeAttachment {
	b.t.Helper()
	cell, ref := base.Spec.CellRef, runtimev1alpha1.HostReference{Name: host, UID: types.UID(host + "-uid"), Generation: "x-of-" + host}
	va := placedGrant()
	va.Namespace, va.Name, va.UID = cell.Name, base.Name+".1", types.UID("copy-of-"+base.Name)
	va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	va.Spec.CellRef, va.Spec.Epoch, va.Spec.Delegation = cell, base.Spec.Epoch+1, nil
	va.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web", UID: base.Spec.InstanceUID, GrantUID: base.UID}
	reason := runtimev1alpha1.ReasonReady
	if from := base.Spec.Delegation.From; from != nil {
		va.Spec.Mode, va.Spec.AssignmentRef.FromGrantUID, reason = runtimev1alpha1.GrantModeMigrationTarget, from.GrantUID, runtimev1alpha1.ReasonMigrationTarget
	}
	b.ok(b.Create(b.t.Context(), va))
	b.report(va, ref, address)
	b.bind(va, 1, ref)
	b.pass(b.cells[cell.Name], va)
	b.expect(va, reason, "the cell published it")
	if va.Status.Authorization == nil {
		b.t.Fatalf("host %s is not authorized: %+v", host, va.Status.Conditions)
	}
	b.ok(b.backend.Connect(va.BackendAttachmentID(), host, va.Status.Authorization.Credential))
	return va
}

// report is what va's cell knows of host for the pool.
func (b *betweenCells) report(va *runtimev1alpha1.VolumeAttachment, host runtimev1alpha1.HostReference, addresses ...string) *runtimev1alpha1.HostProviderStatus {
	b.t.Helper()
	r := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(va.Spec.CellRef.UID, host.UID, runtimev1alpha1.ProviderVolumePool, "")},
		Spec:       runtimev1alpha1.HostProviderStatusSpec{HostRef: host, Addresses: addresses}}
	b.ok(b.Create(b.t.Context(), r))
	return r
}

// bind has va's cell bind it to host at revision, and that host hold it.
func (b *betweenCells) bind(va *runtimev1alpha1.VolumeAttachment, revision int64, host runtimev1alpha1.HostReference) {
	b.t.Helper()
	va.Labels[runtimev1alpha1.LabelHost] = host.Name
	va.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: string(host.UID)}
	controllerutil.AddFinalizer(va, runtimev1alpha1.FinalizerComputelet)
	b.ok(b.Update(b.t.Context(), va))
	va.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: revision, HostRef: host, InstanceUID: "i", MachineEpoch: 7}
	b.ok(b.Status().Update(b.t.Context(), va))
}

// takeOver has the cell of va, a live migration's target, promote it.
func (b *betweenCells) takeOver(va *runtimev1alpha1.VolumeAttachment) {
	b.t.Helper()
	va.Spec.Mode = runtimev1alpha1.GrantModeActive
	b.ok(b.Update(b.t.Context(), va))
	b.pass(b.cells[va.Namespace], va)
	b.expect(va, runtimev1alpha1.ReasonReady, "its cell takes the Machine over")
	if va.Status.PromotedEpoch != va.Spec.Epoch {
		b.t.Fatalf("grant %s is not promoted: %+v", va.Name, va.Status)
	}
}

// release deletes va, and checks that the library is done with it.
func (b *betweenCells) release(r reconcile.Reconciler, va *runtimev1alpha1.VolumeAttachment) {
	b.t.Helper()
	b.ok(b.Delete(b.t.Context(), va))
	b.pass(r, va)
	if left := (&runtimev1alpha1.VolumeAttachment{}); b.Get(b.t.Context(), client.ObjectKeyFromObject(va), left) == nil && slices.Contains(left.Finalizers, storagev1alpha1.FinalizerVolumeProvider) {
		b.t.Fatalf("the release of %s does not end: %+v", va.Name, left.Status.Conditions)
	}
}

// leave has va's host let go of it, and releases it.
func (b *betweenCells) leave(va *runtimev1alpha1.VolumeAttachment) {
	b.t.Helper()
	b.backend.Disconnect(va.Labels[runtimev1alpha1.LabelHost])
	va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	b.ok(b.Update(b.t.Context(), va))
	b.release(b.cells[va.Namespace], va)
}

// decide is central's Fence once the host of target, which was to receive the Machine from
// another cell, is lost: up to the base epoch of the prepared assignment, whose base grant
// is base.
func (b *betweenCells) decide(base, target *runtimev1alpha1.VolumeAttachment, address string) {
	b.t.Helper()
	enforcer := runtimev1alpha1.VolumePoolEnforcer(testPool)
	f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "decision", UID: "f", Generation: 1}, Spec: runtimev1alpha1.FenceSpec{
		MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: base.Spec.Epoch, Reason: runtimev1alpha1.FenceReasonHostLost,
		Volumes:   []runtimev1alpha1.FenceVolume{{VolumeUID: "v-uid", Pool: testPool, UpToEpoch: base.Spec.Epoch}},
		Enforcers: []string{enforcer}, HostAddresses: []string{address}, HostExclusionRequired: true}}
	b.ok(b.Create(b.t.Context(), f))
	b.pass(b.fences, f)
	if !runtimev1alpha1.Enforced(f, enforcer) {
		b.t.Fatalf("the Fence is not enforced: %+v", f.Status)
	}
}

// newHostLost is a Machine that left cell-a for cell-b, where the host that was to receive
// it is lost. Central decided that nobody has it. The base grant and the target's grant
// of that move are still there.
func newHostLost(t *testing.T) (b *betweenCells, base, target *runtimev1alpha1.VolumeAttachment) {
	t.Helper()
	b = newBetweenCells(t)
	first := b.assign(1, "cell-a", 0)
	source := b.run(first, "host-a1", "192.0.2.1")
	base = b.assign(2, "cell-b", 1)
	target = b.run(base, "host-b1", "192.0.2.17")
	b.leave(source)
	b.decide(base, target, "192.0.2.17")
	b.release(b.central, first)
	return b, base, target
}

// TestTheNewHostOfAMoveIsLost: after central's Fence, whose epoch lies below the target's,
// the release of the prepared delegation and that of its target both end, in either
// order. The lost host still has the target's grant.
func TestTheNewHostOfAMoveIsLost(t *testing.T) {
	for _, baseFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("the base grant first %v", baseFirst), func(t *testing.T) {
			b, base, target := newHostLost(t)
			if baseFirst {
				b.release(b.central, base)
				b.release(b.cells["cell-b"], target)
			} else {
				b.release(b.cells["cell-b"], target)
				b.release(b.central, base)
			}
			if b.backend.CanWrite("host-b1") {
				t.Error("the lost host may write")
			}
		})
	}
}

// TestTheNextMoveAfterALostHost: the Machine runs again, and moves live once more, while
// the lost host still has the grant of the first move. What is left of that one stands in
// the way of nothing, and its late release takes nothing from the Machine.
func TestTheNextMoveAfterALostHost(t *testing.T) {
	b, base, target := newHostLost(t)
	again := b.run(b.assign(3, "cell-a", 0), "host-a2", "192.0.2.2")
	if !b.backend.CanWrite("host-a2") {
		t.Fatal("the Machine's new host may not write")
	}
	next := b.run(b.assign(4, "cell-b", 3), "host-b2", "192.0.2.18")
	b.leave(again)
	b.takeOver(next)

	b.release(b.cells["cell-b"], target)
	b.release(b.central, base)
	b.pass(b.cells["cell-b"], next)
	b.expect(next, runtimev1alpha1.ReasonReady, "after the late release of the first move")
	if !b.backend.CanWrite("host-b2") || b.backend.CanWrite("host-b1") {
		t.Errorf("the host of the second move may write: %v, the lost one: %v", b.backend.CanWrite("host-b2"), b.backend.CanWrite("host-b1"))
	}
}
