// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// lostPrefix starts every Lost condition's message: the loss ID follows.
const lostPrefix = "loss "

// LostMessage is the message of a ComputeCell's Lost condition for the loss
// lossID: "loss <lossID>: <detail>", which LossID reads back.
func LostMessage(lossID, detail string) string {
	return lostPrefix + lossID + ": " + detail
}

// LossID is the loss ID of cell's current loss: the one its Lost=True
// condition names (see LostMessage); "" while the cell is not Lost, or its
// Lost names none.
func LossID(cell *ComputeCell) string {
	c := meta.FindStatusCondition(cell.Status.Conditions, ConditionLost)
	if c == nil || c.Status != metav1.ConditionTrue {
		return ""
	}
	rest, ok := strings.CutPrefix(c.Message, lostPrefix)
	if !ok {
		return ""
	}
	id, _, ok := strings.Cut(rest, ":")
	if !ok {
		return ""
	}
	return id
}

// ExclusionConfirmed reports whether the operator confirmed, on cell, the
// exclusion of its current loss: cell is Lost, and its
// AnnotationExclusionConfirmed names that loss's ID. A confirmation of an
// earlier loss confirms nothing.
func ExclusionConfirmed(cell *ComputeCell) bool {
	id := LossID(cell)
	return id != "" && cell.Annotations[AnnotationExclusionConfirmed] == id
}

// RetiredAndEmpty reports whether c is Retired and nothing names it any more, as
// the CellReconciler found (its condition Retired). Until then Retired is not
// final, and all that serves the cell stays: what is left there ends only with
// their answers.
func RetiredAndEmpty(c *ComputeCell) bool {
	return c.Spec.Lifecycle == CellRetired && meta.IsStatusConditionTrue(c.Status.Conditions, ConditionRetired)
}
