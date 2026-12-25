// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// onHost is a grant of the Machine's volume on a host of cell-a, and its base grant.
func (b *betweenCells) onHost() (base, va *runtimev1alpha1.VolumeAttachment) {
	b.t.Helper()
	base = b.assign(1, "cell-a", 0)
	va = b.run(base, "host-a1", "192.0.2.1")
	va.Labels[runtimev1alpha1.LabelMachineUID] = "m-uid"
	b.ok(b.Update(b.t.Context(), va))
	return base, va
}

// cutOff is the Fence of va's cell for the epoch of va, whose assignment has the base
// grant base. The host lost is lost. The library enforces the Fence, and the cell
// completes it.
func (b *betweenCells) cutOff(base, va *runtimev1alpha1.VolumeAttachment, lost runtimev1alpha1.HostReference) *runtimev1alpha1.Fence {
	b.t.Helper()
	enforcer := runtimev1alpha1.VolumePoolEnforcer(testPool)
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: va.Namespace, Name: "web.e1", UID: "f", Generation: 1,
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: va.Labels[runtimev1alpha1.LabelMachineUID]}},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web", UID: base.Spec.InstanceUID},
			Volumes:       []runtimev1alpha1.FenceVolume{{VolumeUID: "v-uid", Pool: testPool, UpToEpoch: va.Spec.Epoch}},
			Enforcers:     []string{enforcer}, LostHosts: []runtimev1alpha1.HostReference{lost}, HostAddresses: []string{"192.0.2.1"}, HostExclusionRequired: true}}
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

// TestTheGrantOfALostHostWaitsForIt: a Complete Fence cut the host off, and its grant is
// being deleted. The library keeps its hold on it until the host is back. The backend asks
// for nothing: it takes central's end of the delegation.
func TestTheGrantOfALostHostWaitsForIt(t *testing.T) {
	b := newBetweenCells(t)
	base, va := b.onHost()
	b.complete(b.cutOff(base, va, va.Status.HostBinding.HostRef))
	if b.backend.CanWrite("host-a1") {
		t.Fatal("the lost host may write under a Complete Fence")
	}
	if f := (&runtimev1alpha1.Fence{}); b.Get(t.Context(), client.ObjectKey{Namespace: va.Namespace, Name: "web.e1"}, f) != nil || !lifecycle.Complete(f) || !lifecycle.Covers(f, va) {
		t.Fatalf("no Complete Fence covers the grant: %+v", f)
	}
	if b.letsGo(va) {
		t.Fatal("the library let go of the grant before its host did")
	}
	b.release(b.central, base)
}
