// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ectobase/ectobase/internal/controllers/cell"
)

// The gating is asymmetric: a sequence first seen (a restart, a leadership
// change) is no evidence of a live cell, so it is Unknown until it advances
// once; and it turns False once the deadline passes without progress.
func TestHealthReported(t *testing.T) {
	var o cell.SequenceObserver
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	deadline := 100 * time.Second
	if st, next := o.Reported("cell-a", 5, t0, deadline); st != metav1.ConditionUnknown || next != deadline {
		t.Fatalf("first observation: %s, next %v", st, next)
	}
	if st, next := o.Reported("cell-a", 5, t0.Add(99*time.Second), deadline); st != metav1.ConditionUnknown || next != time.Second {
		t.Fatalf("within the deadline, no progress seen yet: %s, next %v", st, next)
	}
	if st, _ := o.Reported("cell-a", 5, t0.Add(101*time.Second), deadline); st != metav1.ConditionFalse {
		t.Fatalf("past the deadline without progress: %s", st)
	}
	if st, next := o.Reported("cell-a", 6, t0.Add(102*time.Second), deadline); st != metav1.ConditionTrue || next != deadline {
		t.Fatalf("progress observed: %s, next %v", st, next)
	}
	if st, _ := o.Reported("cell-a", 6, t0.Add(203*time.Second), deadline); st != metav1.ConditionFalse {
		t.Fatalf("stalled after progress: %s", st)
	}
	// A regression (a restored object) is no progress.
	if st, _ := o.Reported("cell-a", 4, t0.Add(250*time.Second), deadline); st != metav1.ConditionFalse {
		t.Fatalf("a lower sequence is no progress: %s", st)
	}
	// Cells are observed apart.
	if st, _ := o.Reported("cell-b", 4, t0.Add(250*time.Second), deadline); st != metav1.ConditionUnknown {
		t.Fatalf("another cell's first observation: %s", st)
	}
	o.Reset() // leadership change: nothing seen advance yet
	if st, _ := o.Reported("cell-a", 4, t0.Add(300*time.Second), deadline); st != metav1.ConditionUnknown {
		t.Fatalf("after a reset: %s", st)
	}
	if st, _ := o.Reported("cell-a", 5, t0.Add(301*time.Second), deadline); st != metav1.ConditionTrue {
		t.Fatalf("after a reset, once it advances: %s", st)
	}
	o.Forget("cell-a")
	if st, _ := o.Reported("cell-a", 4, t0.Add(500*time.Second), deadline); st != metav1.ConditionUnknown {
		t.Fatalf("after forgetting: %s", st)
	}
}

func TestCapLeaseDuration(t *testing.T) {
	long, short := int32(3600), int32(40)
	l := &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{LeaseDurationSeconds: &long}}
	if got := cell.CapLeaseDuration(l, 2*time.Minute); *got.Spec.LeaseDurationSeconds != 120 || *l.Spec.LeaseDurationSeconds != 3600 {
		t.Fatalf("capped %d, original %d", *got.Spec.LeaseDurationSeconds, *l.Spec.LeaseDurationSeconds)
	}
	s := &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{LeaseDurationSeconds: &short}}
	if got := cell.CapLeaseDuration(s, 2*time.Minute); got != s {
		t.Fatal("a shorter Lease is kept")
	}
	if cell.CapLeaseDuration(nil, time.Minute) != nil {
		t.Fatal("nil")
	}
}
