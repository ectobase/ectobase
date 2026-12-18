// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// BindingAgrees reports whether cell and pool name each other: the cell's
// spec.pool is the pool, and the pool's spec.cellRef names this cell by
// name and UID (not an earlier incarnation). Either nil disagrees.
func BindingAgrees(cell *computev1alpha1.ComputeCell, pool *computev1alpha1.MachinePool) bool {
	return cell != nil && pool != nil && pool.Spec.CellRef != nil &&
		pool.Spec.CellRef.Name == cell.Name && pool.Spec.CellRef.UID == cell.UID && cell.Spec.Pool == pool.Name
}

// Registered is the cell's Registered condition (spec §3.5, §4), the first
// failing check deciding: revoked; the pool binding, both ways (pool nil
// when the pool does not exist); a registration recorded; and the
// principal sa (nil when gone) still the one that registered.
func Registered(cell *computev1alpha1.ComputeCell, pool *computev1alpha1.MachinePool, sa *corev1.ServiceAccount) metav1.Condition {
	c := metav1.Condition{Type: computev1alpha1.ConditionRegistered, Status: metav1.ConditionFalse, ObservedGeneration: cell.Generation}
	reg := cell.Status.Registration
	switch {
	case cell.Spec.Revoked:
		c.Reason, c.Message = computev1alpha1.ReasonRevoked, "the cell is revoked (spec.revoked)"
	case pool == nil:
		c.Reason, c.Message = computev1alpha1.ReasonPoolMismatch, fmt.Sprintf("MachinePool %s does not exist", cell.Spec.Pool)
	case !BindingAgrees(cell, pool):
		c.Reason, c.Message = computev1alpha1.ReasonPoolMismatch, fmt.Sprintf("MachinePool %s does not name this cell (%s) in spec.cellRef", pool.Name, cell.UID)
	case reg == nil:
		c.Reason, c.Message = computev1alpha1.ReasonNotRegistered, "no broker registered the cell yet"
	case sa == nil:
		c.Reason, c.Message = computev1alpha1.ReasonPrincipalMismatch, fmt.Sprintf("the principal ServiceAccount %s/%s does not exist", computev1alpha1.CellNamespace, cell.Name)
	case sa.UID != reg.PrincipalUID:
		c.Reason, c.Message = computev1alpha1.ReasonPrincipalMismatch, fmt.Sprintf("the principal ServiceAccount is %s, the registration names %s", sa.UID, reg.PrincipalUID)
	default:
		c.Status, c.Reason = metav1.ConditionTrue, computev1alpha1.ReasonRegistered
		c.Message = fmt.Sprintf("registered by cell identity %s, principal %s", reg.CellIdentityUID, reg.PrincipalUID)
	}
	return c
}
