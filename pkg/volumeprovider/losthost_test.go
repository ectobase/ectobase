// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"slices"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
)

// onHost is a grant of the Machine's volume on a host of cell-a, and its base grant.
func (b *betweenCells) onHost() (base, va *runtimev1alpha1.VolumeAttachment) {
	b.t.Helper()
	base = b.assign(1, "cell-a", 0)
	va = b.run(base, "host-a1", "192.0.2.1")
	va.Labels[runtimev1alpha1.LabelMachineUID], va.Labels[runtimev1alpha1.LabelEpoch] = "m-uid", "7" // the volume counts epochs of its own
	b.ok(b.Update(b.t.Context(), va))
	return base, va
}

// cutOff is the Fence of va's cell for the lost host of the execution of epoch, up to va's
// volume epoch, and of the assignment that has the base grant base. The library enforces
// the Fence, and the cell completes it.
func (b *betweenCells) cutOff(base, va *runtimev1alpha1.VolumeAttachment, epoch int64) *runtimev1alpha1.Fence {
	b.t.Helper()
	enforcer := runtimev1alpha1.VolumePoolEnforcer(testPool)
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: va.Namespace, Name: "web.e1", UID: "f", Generation: 1,
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: va.Labels[runtimev1alpha1.LabelMachineUID]}},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: epoch, Reason: runtimev1alpha1.FenceReasonHostLost,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web", UID: base.Spec.InstanceUID},
			Volumes:       []runtimev1alpha1.FenceVolume{{VolumeUID: "v-uid", Pool: testPool, UpToEpoch: va.Spec.Epoch}},
			Enforcers:     []string{enforcer}, HostAddresses: []string{"192.0.2.1"}, HostExclusionRequired: true}}
	b.ok(b.Create(b.t.Context(), f))
	cell := b.cells[va.Namespace]
	b.pass(&fenceReconciler{Client: b, inCell: true, pool: testPool, resync: cell.resync, callTimeout: cell.callTimeout, eps: cell.eps, volumes: cell.volumes}, f)
	if !runtimev1alpha1.Enforced(f, enforcer) {
		b.t.Fatalf("the Fence is not enforced: %+v", f.Status)
	}
	return f
}

func (b *betweenCells) complete(f *runtimev1alpha1.Fence) {
	b.t.Helper()
	meta.SetStatusCondition(&f.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonEnforced})
	b.ok(b.Status().Update(b.t.Context(), f))
}

// letsGo deletes va, whose host still has it, and reports whether the library lets go of it.
func (b *betweenCells) letsGo(va *runtimev1alpha1.VolumeAttachment) bool {
	b.t.Helper()
	b.ok(b.Delete(b.t.Context(), va))
	b.pass(b.cells[va.Namespace], va)
	b.ok(b.Get(b.t.Context(), client.ObjectKeyFromObject(va), va))
	if !slices.Contains(va.Finalizers, runtimev1alpha1.FinalizerComputelet) {
		b.t.Fatalf("grant %s has lost its host's hold: %v", va.Name, va.Finalizers)
	}
	return !slices.Contains(va.Finalizers, storagev1alpha1.FinalizerVolumeProvider)
}

// TestTheGrantOfALostHostGoes: the cell cut the lost host off, and the grant is being
// deleted. The library lets go of it while the host is away, and the delegation ends. Once
// the host is back and lets go too, nothing of the grant is left.
func TestTheGrantOfALostHostGoes(t *testing.T) {
	b := newBetweenCells(t)
	base, va := b.onHost()
	f := b.cutOff(base, va, 7)
	b.complete(f)
	if b.backend.CanWrite("host-a1") {
		t.Fatal("the lost host may write under a Complete Fence")
	}
	if got := b.cells["cell-a"].grantsOfFence(t.Context(), f); !slices.Equal(got, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(va)}}) {
		t.Errorf("the Fence brings a pass over %v, want its Machine's grant", got)
	}
	if !b.letsGo(va) {
		t.Fatal("the library waits for the lost host")
	}
	if b.backend.CanWrite("host-a1") {
		t.Error("the lost host may write after the release")
	}
	b.release(b.central, base)

	va.Finalizers = nil
	b.ok(b.Update(t.Context(), va))
	if err := b.Get(t.Context(), client.ObjectKeyFromObject(va), va); !apierrors.IsNotFound(err) {
		t.Errorf("the grant is still there after its host let go: %v, %v", va.Finalizers, err)
	}
}

// TestTheGrantOfASourceCutOffAtTheHandoverGoes: the target of a live migration took over,
// and the source was cut off for that. The library lets go of the source's grant while that
// host still holds it, and publishes nothing for it before.
func TestTheGrantOfASourceCutOffAtTheHandoverGoes(t *testing.T) {
	b := newBetweenCells(t)
	base, va := b.onHost()
	_, err := b.cells[va.Namespace].volumes.Fence(cellconn.WithAssignment(t.Context(), base.Spec.InstanceUID),
		&volumeruntimev1alpha1.FenceRequest{VolumeId: "v-uid", UpToEpoch: va.Spec.Epoch, Reason: cellconn.ReasonHandover})
	b.ok(err)
	target := va.DeepCopy()
	target.Spec.InstanceName = "web.e8"
	b.ok(b.cells[va.Namespace].showCutOff(t.Context(), va, target))
	b.pass(b.cells[va.Namespace], va) // not deleted yet: what it says stays
	if !cutOffAtHandover(va) {
		t.Fatalf("the source's grant does not say any more that it was cut off: %+v", va.Status.Conditions)
	}
	if !b.letsGo(va) {
		t.Fatal("the library waits for a host that was cut off")
	}
	if b.backend.CanWrite("host-a1") {
		t.Error("the source's host may write after the release")
	}
	b.release(b.central, base)
}

// TestTheGrantOfAHostThatIsNotLostWaitsForIt: whatever else ended the epoch, a host that
// may still say how it let go is waited for, and the grant goes with its word.
func TestTheGrantOfAHostThatIsNotLostWaitsForIt(t *testing.T) {
	for name, end := range map[string]func(b *betweenCells, base, va *runtimev1alpha1.VolumeAttachment){
		// A live migration's target on a lost host: its Fence covers the source's epoch.
		"the Fence is another host's": func(b *betweenCells, base, va *runtimev1alpha1.VolumeAttachment) {
			b.complete(b.cutOff(base, va, 8))
		},
		"the Fence is of another assignment": func(b *betweenCells, base, va *runtimev1alpha1.VolumeAttachment) {
			f := b.cutOff(base, va, 7)
			f.Spec.AssignmentRef.UID = "another"
			b.ok(b.Update(b.t.Context(), f))
			b.complete(f)
		},
		"the source was fenced at the handover's deadline, and the target is not promoted yet": func(b *betweenCells, base, va *runtimev1alpha1.VolumeAttachment) {
			_, err := b.cells[va.Namespace].volumes.Fence(cellconn.WithAssignment(t.Context(), base.Spec.InstanceUID),
				&volumeruntimev1alpha1.FenceRequest{VolumeId: "v-uid", UpToEpoch: va.Spec.Epoch, Reason: cellconn.ReasonHandover})
			b.ok(err)
		},
		"the lost host's Fence is not Complete": func(b *betweenCells, base, va *runtimev1alpha1.VolumeAttachment) {
			b.cutOff(base, va, 7)
		},
		"the lost host's Fence is of an epoch before": func(b *betweenCells, base, va *runtimev1alpha1.VolumeAttachment) {
			before := va.DeepCopy()
			before.Spec.Epoch--
			b.complete(b.cutOff(base, before, 6))
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBetweenCells(t)
			base, va := b.onHost()
			end(b, base, va)
			if b.letsGo(va) {
				t.Fatal("the library let go of the grant before its host did")
			}
			b.backend.Disconnect("host-a1")
			va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
			b.ok(b.Update(t.Context(), va))
			b.pass(b.cells[va.Namespace], va)
			if err := b.Get(t.Context(), client.ObjectKeyFromObject(va), va); !apierrors.IsNotFound(err) {
				t.Errorf("the grant stays after its host let go: %v, %v", va.Finalizers, err)
			}
		})
	}
}
