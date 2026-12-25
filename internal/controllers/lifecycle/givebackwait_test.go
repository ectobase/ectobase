// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestRoundsOfTheCellsGetRarer: two cells, in both of which central sees room, give a
// Machine back again and again. Inside a round the other cell is asked at once, and the
// first round that repeats begins at once. From then on the time between two rounds
// doubles, up to the longest.
func TestRoundsOfTheCellsGetRarer(t *testing.T) {
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	m := testMachine()
	m.Status.Epoch, m.Status.DelegatedUpToEpoch = 1, 1+runtimev1alpha1.DelegatedEpochs
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(m).WithStatusSubresource(m).Build()
	r := &Reconciler{Client: c, APIReader: c, Now: func() time.Time { return now },
		ineligible: func(context.Context, *computev1alpha1.Machine, int64) (*metav1.Condition, error) { return nil, nil }}

	var avoid []string     // as the instance controller sets it (activeOptions)
	var rounds []time.Time // when each began, but for the first
	for i := range 20 {
		cell, epoch := []string{"cell-a", "cell-b"}[i%2], m.Status.Epoch
		now = now.Add(time.Second)
		a := &runtimev1alpha1.MachineInstance{
			Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: epoch, CellRef: &runtimev1alpha1.CellObjectReference{Name: cell}, AvoidCells: avoid},
			Status: runtimev1alpha1.MachineInstanceStatus{
				Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseRevoked},
				Execution: &runtimev1alpha1.InstanceExecution{Epoch: epoch + 1,
					Release: &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionNoRoom, Since: metav1.NewTime(now)}}}}
		now = now.Add(2 * time.Second) // central ends the range
		asked := now
		for m.Status.Epoch == epoch {
			res, err := r.nextDelegation(t.Context(), m, a)
			if err != nil {
				t.Fatal(err)
			}
			now = now.Add(res.RequeueAfter)
			if err := c.Get(t.Context(), client.ObjectKeyFromObject(m), m); err != nil {
				t.Fatal(err)
			}
		}
		if slices.Contains(avoid, cell) { // both had it: a new round
			rounds, avoid = append(rounds, now), nil
		} else if now != asked {
			t.Fatalf("handover %d: a cell that was not asked in this round waits %s", i, now.Sub(asked))
		}
		avoid = append(slices.Clone(avoid), cell)
	}
	if first := rounds[0].Sub(time.Date(2026, 12, 26, 10, 0, 9, 0, time.UTC)); first != 0 {
		t.Errorf("the first round that repeats waits %s", first)
	}
	var between []time.Duration
	for i := range rounds[1:] {
		between = append(between, rounds[i+1].Sub(rounds[i]))
	}
	want := []time.Duration{12 * time.Second, 24 * time.Second, 48 * time.Second, 96 * time.Second, 192 * time.Second,
		DefaultMaxAdvanceBackoff, DefaultMaxAdvanceBackoff, DefaultMaxAdvanceBackoff}
	if !slices.Equal(between, want) {
		t.Errorf("the rounds begin %v after one another, want %v", between, want)
	}
}
