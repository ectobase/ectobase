// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"testing"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Who has a Machine that goes from the cell a to the cell b in the attempt x, by what the
// cells said last. The last word of a cell that is cut off may be an old one.
func TestResponsible(t *testing.T) {
	const x = "x"
	assignment := func(cell string, epoch int64, phase runtimev1alpha1.DelegationPhase, says runtimev1alpha1.HandoverState) *runtimev1alpha1.MachineInstance {
		a := &runtimev1alpha1.MachineInstance{}
		a.Spec.Role, a.Spec.Epoch = runtimev1alpha1.RoleAssignment, epoch
		a.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: cell}
		a.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: phase}
		a.Status.Execution = &runtimev1alpha1.InstanceExecution{}
		if says != "" {
			a.Status.Execution.Handover = &runtimev1alpha1.ExecutionHandover{AttemptID: x, State: says}
		}
		return a
	}
	const active, revoked = runtimev1alpha1.DelegationPhaseActive, runtimev1alpha1.DelegationPhaseRevoked
	for name, tc := range map[string]struct {
		phase          runtimev1alpha1.DelegationPhase
		source, target runtimev1alpha1.HandoverState
		over           bool // the attempt
		unordered      bool // no order to send the guest is on record
		gaveBack       bool // its cell had no room
		want, to       string
	}{
		"nothing moves":                         {phase: active, over: true, want: "a"},
		"its range ended":                       {phase: revoked, over: true, want: ResponsibleCentral},
		"the other cell prepares":               {phase: active, target: runtimev1alpha1.HandoverReceiving, want: "a"},
		"it is being sent":                      {phase: active, source: runtimev1alpha1.HandoverSending, target: runtimev1alpha1.HandoverReceiving, to: "b"},
		"it left":                               {phase: active, source: runtimev1alpha1.HandoverLeft, target: runtimev1alpha1.HandoverReceiving, to: "b"},
		"it stayed":                             {phase: active, source: runtimev1alpha1.HandoverStayed, target: runtimev1alpha1.HandoverReceiving, want: "a"},
		"the other cell says so too early":      {phase: active, target: runtimev1alpha1.HandoverTookOver, unordered: true, want: "a"},
		"it says so although the guest stayed":  {phase: active, source: runtimev1alpha1.HandoverStayed, target: runtimev1alpha1.HandoverTookOver, unordered: true, want: "a"},
		"the other cell has it":                 {phase: active, source: runtimev1alpha1.HandoverLeft, target: runtimev1alpha1.HandoverTookOver, want: "b"},
		"it has it before the first says so":    {phase: active, source: runtimev1alpha1.HandoverSending, target: runtimev1alpha1.HandoverTookOver, want: "b"},
		"central decided after it left":         {phase: active, source: runtimev1alpha1.HandoverLeft, over: true, want: ResponsibleCentral},
		"central decided, its last word is old": {phase: active, source: runtimev1alpha1.HandoverSending, over: true, want: ResponsibleCentral},
		"it stayed, and the attempt is over":    {phase: active, source: runtimev1alpha1.HandoverStayed, over: true, want: "a"},
		"its cell gave it back":                 {phase: active, over: true, gaveBack: true, want: ResponsibleCentral},
		"its cell gave it back during a move":   {phase: active, gaveBack: true, want: ResponsibleCentral},
	} {
		t.Run(name, func(t *testing.T) {
			m := &computev1alpha1.Machine{}
			m.Status.Epoch = 1
			if !tc.over {
				m.Status.Migration = &computev1alpha1.MachineMigrationStatus{Phase: "Migrating", AttemptID: x, HandedOff: "tcp:h2"}
				if tc.unordered {
					m.Status.Migration.HandedOff = ""
				}
			}
			a := assignment("a", 1, tc.phase, tc.source)
			if tc.gaveBack {
				a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionNoRoom}
			}
			got := Responsible(m, a, assignment("b", 1003, active, tc.target))
			if got.Name != tc.want || got.MovingTo != tc.to {
				t.Errorf("it is %q, moving to %q, want %q moving to %q", got.Name, got.MovingTo, tc.want, tc.to)
			}
		})
	}
}
