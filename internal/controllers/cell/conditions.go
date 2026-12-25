// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// Registered is the cell's Registered condition (spec §3.5, §4), the first
// failing check deciding: revoked; and a registration recorded.
func Registered(cell *computev1alpha1.ComputeCell) metav1.Condition {
	c := metav1.Condition{Type: computev1alpha1.ConditionRegistered, Status: metav1.ConditionFalse, ObservedGeneration: cell.Generation}
	reg := cell.Status.Registration
	switch {
	case cell.Spec.Revoked:
		c.Reason, c.Message = computev1alpha1.ReasonRevoked, "the cell is revoked (spec.revoked)"
	case reg == nil:
		c.Reason, c.Message = computev1alpha1.ReasonNotRegistered, "no broker registered the cell yet"
	default:
		c.Status, c.Reason = metav1.ConditionTrue, computev1alpha1.ReasonRegistered
		c.Message = fmt.Sprintf("registered by cell identity %s", reg.CellIdentityUID)
	}
	return c
}
