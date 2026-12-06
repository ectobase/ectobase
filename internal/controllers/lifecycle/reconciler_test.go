// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestTheMachineReconcilerRunsOneWorker(t *testing.T) {
	if got := controllerOptions().MaxConcurrentReconciles; got != 1 {
		t.Fatalf("MaxConcurrentReconciles = %d, want 1: the lifecycle controller runs a single worker", got)
	}
}

func TestNextAdvance(t *testing.T) {
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	const floor, ceiling = 10 * time.Second, 5 * time.Minute
	for _, tt := range []struct {
		name             string
		fenced, previous time.Duration // after t0
		want             time.Duration // after the advance at t0
	}{
		{"Fences moments apart: the floor", 2 * time.Second, 0, floor},
		{"the floor apart: twice that", 11 * time.Second, 0, 22 * time.Second},
		{"twice the floor apart: four times", 21 * time.Second, 0, 42 * time.Second},
		{"close to the ceiling apart: the ceiling", 4 * time.Minute, 0, ceiling},
		{"the ceiling apart: the ceiling still", ceiling + time.Second, 0, ceiling},
		{"further apart than twice the ceiling: no loop, the floor", 2*ceiling + time.Second, 0, floor},
		{"an hour apart: the floor", time.Hour, 0, floor},
	} {
		got := NextAdvance(t0, t0.Add(tt.fenced), t0.Add(tt.previous), floor, ceiling)
		if want := t0.Add(tt.want); !got.Equal(want) {
			t.Errorf("%s: next advance after %s, want after %s", tt.name, got.Sub(t0), tt.want)
		}
	}
}

func TestPlacedBeforeLost(t *testing.T) {
	lostAt := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	pool := func(status metav1.ConditionStatus) *computev1alpha1.MachinePool {
		mp := &computev1alpha1.MachinePool{}
		if status != "" {
			mp.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: status, LastTransitionTime: metav1.NewTime(lostAt)}}
		}
		return mp
	}
	created := func(at time.Time) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(at)}}
	}
	// scheduled is an instance created at createdAt, by the apiserver's
	// clock, and placed at at, by the scheduler's, the pool reconciler's.
	scheduled := func(createdAt, at time.Time) *runtimev1alpha1.MachineInstance {
		inst := created(createdAt)
		inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)}}
		return inst
	}
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		pool *computev1alpha1.MachinePool
		want bool
	}{
		{"created before the pool was Lost", created(lostAt.Add(-time.Minute)), pool(metav1.ConditionTrue), true},
		{"created the second the pool was Lost", created(lostAt), pool(metav1.ConditionTrue), true},
		{"created after the pool was Lost", created(lostAt.Add(time.Second)), pool(metav1.ConditionTrue), false},
		{"on a pool that is not Lost", created(lostAt.Add(-time.Minute)), pool(metav1.ConditionFalse), false},
		{"on a pool without the condition", created(lostAt.Add(-time.Minute)), pool(""), false},
		{"scheduled before the pool was Lost", scheduled(lostAt.Add(-time.Hour), lostAt.Add(-time.Minute)), pool(metav1.ConditionTrue), true},
		{"scheduled the second the pool was Lost", scheduled(lostAt.Add(-time.Hour), lostAt), pool(metav1.ConditionTrue), true},
		{"created before the pool was Lost, but scheduled after", scheduled(lostAt.Add(-time.Minute), lostAt.Add(time.Second)), pool(metav1.ConditionTrue), false},
		{"scheduled before, though the apiserver's clock runs ahead", scheduled(lostAt.Add(time.Hour), lostAt.Add(-time.Minute)), pool(metav1.ConditionTrue), true},
	} {
		if got := PlacedBeforeLost(tt.inst, tt.pool); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestPlacedOnLostPool(t *testing.T) {
	c := PlacedOnLostPool(3, "pool-a")
	if c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonAwaitingOperator {
		t.Errorf("condition = %+v, want Recovery=False/AwaitingOperator", c)
	}
	for _, want := range []string{"epoch 3", "pool-a", "after it was Lost", computev1alpha1.AnnotationRecover + "=3"} {
		if !strings.Contains(c.Message, want) {
			t.Errorf("message %q does not name %q", c.Message, want)
		}
	}
}
