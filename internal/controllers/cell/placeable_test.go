// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

func TestPlaceable(t *testing.T) {
	good := func() (*computev1alpha1.ComputeCell, *computev1alpha1.MachinePool) {
		cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{Pool: "pool-a", Lifecycle: computev1alpha1.CellActive}}
		for _, t := range []string{computev1alpha1.ConditionRegistered, computev1alpha1.ConditionConnected, computev1alpha1.ConditionHealthReported, computev1alpha1.ConditionSchedulingReady} {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: "x"})
		}
		mp := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}, Spec: computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: "cell-a", UID: "c1"}}}
		return cc, mp
	}
	if ok, why := cell.Placeable(good()); !ok {
		t.Fatalf("a good cell: %s", why)
	}
	for name, spoil := range map[string]func(*computev1alpha1.ComputeCell, *computev1alpha1.MachinePool){
		"no cell": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			*cc = computev1alpha1.ComputeCell{}
		},
		"cordoned": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			cc.Spec.Lifecycle = computev1alpha1.CellCordoned
		},
		"draining": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			cc.Spec.Lifecycle = computev1alpha1.CellDraining
		},
		"revoked":    func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) { cc.Spec.Revoked = true },
		"binding":    func(_ *computev1alpha1.ComputeCell, mp *computev1alpha1.MachinePool) { mp.Spec.CellRef.UID = "c0" },
		"no cellRef": func(_ *computev1alpha1.ComputeCell, mp *computev1alpha1.MachinePool) { mp.Spec.CellRef = nil },
		"deleting": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			cc.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
		},
		"not registered": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionRegistered, Status: metav1.ConditionFalse, Reason: "x"})
		},
		"health stale": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionHealthReported, Status: metav1.ConditionFalse, Reason: "x"})
		},
		"not connected": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			meta.RemoveStatusCondition(&cc.Status.Conditions, computev1alpha1.ConditionConnected)
		},
		"scheduler down": func(cc *computev1alpha1.ComputeCell, _ *computev1alpha1.MachinePool) {
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionUnknown, Reason: "x"})
		},
	} {
		cc, mp := good()
		spoil(cc, mp)
		if ok, why := cell.Placeable(cc, mp); ok || why == "" {
			t.Errorf("%s: placeable (%q)", name, why)
		}
	}
	if ok, _ := cell.Placeable(nil, nil); ok {
		t.Error("nil: placeable")
	}
	_, mp := good()
	if ok, why := cell.Placeable(nil, mp); ok || why != "cell "+mp.Spec.CellRef.Name+" no longer exists" {
		t.Errorf("a pool without its cell: placeable %v (%q)", ok, why)
	}
}
