// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// TestOurs: each side serves the grants of its own, and no grant is both's. One that is
// neither an assignment's nor an execution's is nobody's.
func TestOurs(t *testing.T) {
	plain, base, execution := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.VolumeAttachment{}
	base.Spec.Delegation = &runtimev1alpha1.EpochDelegation{UpToEpoch: 1005}
	execution.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{UID: "a"}
	for name, g := range map[string]*runtimev1alpha1.VolumeAttachment{"plain": plain, "base": base, "execution": execution} {
		cell, central := (&grantReconciler{inCell: true}).ours(g), (&grantReconciler{}).ours(g)
		if cell != (g == execution) || central != (g == base) {
			t.Errorf("%s: the cell's %v, central's %v", name, cell, central)
		}
	}
}

// TestCentralServesNoExecution: central's side makes no call for an execution's grant,
// bound or being deleted, and writes nothing on it. Central's API takes none, so only
// this test shows it.
func TestCentralServesNoExecution(t *testing.T) {
	bound := heldBy(execution(2), &runtimev1alpha1.HostBinding{Revision: 1, InstanceUID: "web.e2", MachineEpoch: 2,
		HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "x"}})
	deleted := execution(2)
	deleted.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	for name, va := range map[string]*runtimev1alpha1.VolumeAttachment{"bound": bound, "being deleted": deleted} {
		h := newHarness(t, va, placedVolume(), standardClass())
		result, err := h.grants.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(va)})
		if err != nil || result != (ctrl.Result{}) || len(h.calls.methods) != 0 || len(h.applies()) != 0 {
			t.Errorf("%s: %+v, %v, calls %v, %d applies", name, result, err, h.calls.methods, len(h.applies()))
		}
	}
}

// TestReleasedBesideTheRecord: the finalizer of the delegation's record goes
// after the provider's, so it does not hold the release back.
func TestReleasedBesideTheRecord(t *testing.T) {
	g := &runtimev1alpha1.VolumeAttachment{}
	g.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation}
	if foreignFinalizers(g) {
		t.Error("a base grant is never released")
	}
	if g.Finalizers = append(g.Finalizers, "example.com/other"); !foreignFinalizers(g) {
		t.Error("another holder does not hold the grant back")
	}
}
