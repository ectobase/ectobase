// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestOnlyALostChangeOfACellEnqueuesItsMachines(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	cell := func(lost metav1.ConditionStatus, since metav1.Time, allocated int64) *computev1alpha1.ComputeCell {
		mp := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", ResourceVersion: "1"}}
		mp.Status.Classes = []computev1alpha1.CellClassStatus{{Name: "small", Allocatable: 4, Allocated: allocated}}
		if lost != "" {
			mp.Status.Conditions = []metav1.Condition{{
				Type: computev1alpha1.ConditionLost, Status: lost, Reason: computev1alpha1.ReasonLeaseExpired, LastTransitionTime: since,
			}}
		}
		return mp
	}
	connected := func(status metav1.ConditionStatus) *computev1alpha1.ComputeCell {
		c := cell("", at, 1)
		c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionConnected, Status: status}}
		return c
	}
	trusted := func(status metav1.ConditionStatus) *computev1alpha1.ComputeCell {
		c := connected(metav1.ConditionTrue)
		c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionTrusted, Status: status})
		return c
	}
	p := lostChanged()

	for _, tt := range []struct {
		name     string
		old, new *computev1alpha1.ComputeCell
		want     bool
	}{
		{"capacity or health changes", cell("", at, 1), cell("", at, 2), false},
		{"capacity changes on a Lost cell", cell(metav1.ConditionTrue, at, 1), cell(metav1.ConditionTrue, at, 2), false},
		{"the cell becomes Lost", cell("", at, 1), cell(metav1.ConditionTrue, at, 1), true},
		{"Lost flips from False", cell(metav1.ConditionFalse, at, 1), cell(metav1.ConditionTrue, at, 1), true},
		{"an operator clears Lost", cell(metav1.ConditionTrue, at, 1), cell(metav1.ConditionFalse, at, 1), true},
		{"Lost is declared anew", cell(metav1.ConditionTrue, at, 1), cell(metav1.ConditionTrue, metav1.NewTime(at.Add(time.Hour)), 1), true},
		{"the cell disconnects", connected(metav1.ConditionTrue), connected(metav1.ConditionFalse), true},
		{"the cell is back", connected(metav1.ConditionFalse), connected(metav1.ConditionTrue), true},
		{"nobody knows yet", cell("", at, 1), connected(metav1.ConditionUnknown), false},
		{"the cell is connected after nobody knew", connected(metav1.ConditionUnknown), connected(metav1.ConditionTrue), true},
		{"the cell becomes Trusted", trusted(metav1.ConditionFalse), trusted(metav1.ConditionTrue), true},
		{"the cell is Trusted no more", trusted(metav1.ConditionTrue), trusted(metav1.ConditionUnknown), true},
		{"the cell stays Trusted", trusted(metav1.ConditionTrue), trusted(metav1.ConditionTrue), false},
		{"the cell connects for the first time", cell("", at, 1), connected(metav1.ConditionTrue), true},
	} {
		if got := p.Update(event.UpdateEvent{ObjectOld: tt.old, ObjectNew: tt.new}); got != tt.want {
			t.Errorf("update, %s: %v, want %v", tt.name, got, tt.want)
		}
	}
	if !p.Create(event.CreateEvent{Object: cell(metav1.ConditionTrue, at, 1)}) {
		t.Error("a cell seen Lost for the first time (a restart's initial list) does not enqueue its Machines")
	}
	if p.Create(event.CreateEvent{Object: cell("", at, 1)}) {
		t.Error("a new cell that is not Lost enqueues Machines")
	}
	if p.Delete(event.DeleteEvent{Object: cell(metav1.ConditionTrue, at, 1)}) {
		t.Error("a deleted cell enqueues Machines: a cell gone triggers nothing")
	}
	if p.Generic(event.GenericEvent{Object: cell(metav1.ConditionTrue, at, 1)}) {
		t.Error("a generic event enqueues Machines")
	}
}

func TestPlacedBeforeLostUsesTheCommit(t *testing.T) {
	lost := metav1.NewTime(time.Date(2026, 12, 18, 10, 0, 30, 0, time.UTC))
	cell := &computev1alpha1.ComputeCell{Status: computev1alpha1.ComputeCellStatus{Conditions: []metav1.Condition{
		{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, LastTransitionTime: lost},
	}}}
	inst := &runtimev1alpha1.MachineInstance{}
	inst.Annotations = map[string]string{runtimev1alpha1.AnnotationPlacedAt: "2026-12-18T10:00:10Z"}
	// Committed at :10, Scheduled=True only at :40, after the loss at :30.
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(time.Date(2026, 12, 18, 10, 0, 40, 0, time.UTC))}}
	if !PlacedBeforeLost(inst, cell) {
		t.Fatal("an instance committed before the loss is a victim, whenever Scheduled turned True")
	}
	inst.Annotations[runtimev1alpha1.AnnotationPlacedAt] = "2026-12-18T10:00:31Z"
	if PlacedBeforeLost(inst, cell) {
		t.Fatal("an instance committed after the loss is no victim")
	}
}
