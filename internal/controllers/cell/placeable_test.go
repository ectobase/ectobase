// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

func TestPlaceable(t *testing.T) {
	good := func() *computev1alpha1.ComputeCell {
		cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive}}
		for _, t := range []string{computev1alpha1.ConditionRegistered, computev1alpha1.ConditionConnected, computev1alpha1.ConditionHealthReported, computev1alpha1.ConditionSchedulingReady, computev1alpha1.ConditionTrusted} {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: "x"})
		}
		return cc
	}
	if ok, why := cell.Placeable(good()); !ok {
		t.Fatalf("a good cell: %s", why)
	}
	for name, spoil := range map[string]func(*computev1alpha1.ComputeCell){
		"an empty cell": func(cc *computev1alpha1.ComputeCell) {
			*cc = computev1alpha1.ComputeCell{}
		},
		"cordoned": func(cc *computev1alpha1.ComputeCell) {
			cc.Spec.Lifecycle = computev1alpha1.CellCordoned
		},
		"draining": func(cc *computev1alpha1.ComputeCell) {
			cc.Spec.Lifecycle = computev1alpha1.CellDraining
		},
		"revoked": func(cc *computev1alpha1.ComputeCell) { cc.Spec.Revoked = true },
		"deleting": func(cc *computev1alpha1.ComputeCell) {
			cc.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
		},
		"not registered": func(cc *computev1alpha1.ComputeCell) {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionRegistered, Status: metav1.ConditionFalse, Reason: "x"})
		},
		"health stale": func(cc *computev1alpha1.ComputeCell) {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionHealthReported, Status: metav1.ConditionFalse, Reason: "x"})
		},
		"not connected": func(cc *computev1alpha1.ComputeCell) {
			meta.RemoveStatusCondition(&cc.Status.Conditions, computev1alpha1.ConditionConnected)
		},
		"without a CA": func(cc *computev1alpha1.ComputeCell) {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionTrusted, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonNoEndpoint})
		},
		"scheduler down": func(cc *computev1alpha1.ComputeCell) {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionUnknown, Reason: "x"})
		},
	} {
		cc := good()
		spoil(cc)
		if ok, why := cell.Placeable(cc); ok || why == "" {
			t.Errorf("%s: placeable (%q)", name, why)
		}
	}

	cc := good()
	meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionFalse, Reason: "x", Message: "none of 2 hosts is eligible"})
	if _, why := cell.Placeable(cc); !strings.HasSuffix(why, " is not SchedulingReady: none of 2 hosts is eligible") {
		t.Errorf("why = %q, want what the condition says", why)
	}
}
