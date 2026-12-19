// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"k8s.io/apimachinery/pkg/api/meta"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// PlaceableConditions are the cell conditions placement requires (plan A
// D-A14; plan C adds Authorized).
var PlaceableConditions = []string{
	computev1alpha1.ConditionRegistered, computev1alpha1.ConditionConnected,
	computev1alpha1.ConditionHealthReported, computev1alpha1.ConditionSchedulingReady,
}

// Placeable reports whether central's scheduler may place new instances on
// pool, whose cell is cell (nil when the pool names none, or it does not
// exist), and why not: the pool and the cell name each other, the cell is
// neither revoked nor being deleted, its lifecycle is Active, and every one
// of PlaceableConditions is True. The pool's own constraints (Lost,
// selectors, capacity, ...) are the scheduler's.
func Placeable(cell *computev1alpha1.ComputeCell, pool *computev1alpha1.MachinePool) (bool, string) {
	switch {
	case cell == nil && pool != nil && pool.Spec.CellRef != nil:
		return false, "cell " + pool.Spec.CellRef.Name + " no longer exists"
	case cell == nil || pool == nil:
		return false, "the pool has no cell"
	case !computev1alpha1.BindingAgrees(cell, pool):
		return false, "the pool and its cell " + cell.Name + " do not name each other"
	case cell.Spec.Revoked:
		return false, "cell " + cell.Name + " is revoked"
	case !cell.DeletionTimestamp.IsZero():
		return false, "cell " + cell.Name + " is being deleted"
	case cell.Spec.Lifecycle != computev1alpha1.CellActive:
		return false, "cell " + cell.Name + " is " + string(cell.Spec.Lifecycle)
	}
	for _, t := range PlaceableConditions {
		if !meta.IsStatusConditionTrue(cell.Status.Conditions, t) {
			return false, "cell " + cell.Name + " is not " + t
		}
	}
	return true, ""
}
