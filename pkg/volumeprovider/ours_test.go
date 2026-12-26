// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"testing"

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
