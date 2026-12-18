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

func TestOnlyALostChangeOfAPoolEnqueuesItsMachines(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	pool := func(lost metav1.ConditionStatus, since metav1.Time, allocated int64) *computev1alpha1.MachinePool {
		mp := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", ResourceVersion: "1"}}
		mp.Status.Classes = []computev1alpha1.MachinePoolClassStatus{{Name: "small", Allocatable: 4, Allocated: allocated}}
		if lost != "" {
			mp.Status.Conditions = []metav1.Condition{{
				Type: computev1alpha1.ConditionLost, Status: lost, Reason: computev1alpha1.ReasonLeaseExpired, LastTransitionTime: since,
			}}
		}
		return mp
	}
	p := lostChanged()

	for _, tt := range []struct {
		name     string
		old, new *computev1alpha1.MachinePool
		want     bool
	}{
		{"capacity changes", pool("", at, 1), pool("", at, 2), false},
		{"capacity changes on a Lost pool", pool(metav1.ConditionTrue, at, 1), pool(metav1.ConditionTrue, at, 2), false},
		{"the pool becomes Lost", pool("", at, 1), pool(metav1.ConditionTrue, at, 1), true},
		{"Lost flips from False", pool(metav1.ConditionFalse, at, 1), pool(metav1.ConditionTrue, at, 1), true},
		{"an operator clears Lost", pool(metav1.ConditionTrue, at, 1), pool(metav1.ConditionFalse, at, 1), true},
		{"Lost is declared anew", pool(metav1.ConditionTrue, at, 1), pool(metav1.ConditionTrue, metav1.NewTime(at.Add(time.Hour)), 1), true},
	} {
		if got := p.Update(event.UpdateEvent{ObjectOld: tt.old, ObjectNew: tt.new}); got != tt.want {
			t.Errorf("update, %s: %v, want %v", tt.name, got, tt.want)
		}
	}
	if !p.Create(event.CreateEvent{Object: pool(metav1.ConditionTrue, at, 1)}) {
		t.Error("a pool seen Lost for the first time (a restart's initial list) does not enqueue its Machines")
	}
	if p.Create(event.CreateEvent{Object: pool("", at, 1)}) {
		t.Error("a new pool that is not Lost enqueues Machines")
	}
	if p.Delete(event.DeleteEvent{Object: pool(metav1.ConditionTrue, at, 1)}) {
		t.Error("a deleted pool enqueues Machines: a pool gone triggers nothing")
	}
	if p.Generic(event.GenericEvent{Object: pool(metav1.ConditionTrue, at, 1)}) {
		t.Error("a generic event enqueues Machines")
	}
}

func TestPlacedBeforeLostUsesTheCommit(t *testing.T) {
	lost := metav1.NewTime(time.Date(2026, 12, 18, 10, 0, 30, 0, time.UTC))
	pool := &computev1alpha1.MachinePool{Status: computev1alpha1.MachinePoolStatus{Conditions: []metav1.Condition{
		{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, LastTransitionTime: lost},
	}}}
	inst := &runtimev1alpha1.MachineInstance{}
	inst.Annotations = map[string]string{runtimev1alpha1.AnnotationPlacedAt: "2026-12-18T10:00:10Z"}
	// Committed at :10, Scheduled=True only at :40, after the loss at :30.
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(time.Date(2026, 12, 18, 10, 0, 40, 0, time.UTC))}}
	if !PlacedBeforeLost(inst, pool) {
		t.Fatal("an instance committed before the loss is a victim, whenever Scheduled turned True")
	}
	inst.Annotations[runtimev1alpha1.AnnotationPlacedAt] = "2026-12-18T10:00:31Z"
	if PlacedBeforeLost(inst, pool) {
		t.Fatal("an instance committed after the loss is no victim")
	}
}
