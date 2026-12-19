// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// BindingAgrees reports whether a cell and a pool name each other, both
// ways (cell-controllers spec §3.1): the cell's spec.pool names the pool,
// and the pool's spec.cellRef names the cell by name and UID. Either may be
// nil (does not exist): then they do not agree. The CellReconciler's
// Registered condition and central's classification of a cell's principal
// decide on it alike.
func BindingAgrees(cell *ComputeCell, pool *MachinePool) bool {
	return cell != nil && pool != nil && pool.Spec.CellRef != nil &&
		pool.Spec.CellRef.Name == cell.Name && pool.Spec.CellRef.UID == cell.UID && cell.Spec.Pool == pool.Name
}
