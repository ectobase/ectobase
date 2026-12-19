// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// executionLostRows check that Promote never succeeds for a machine whose
// execution state is gone (ERI MachineRuntime.Promote): its VMM ended after
// the transfer, before the Promote, or after one whose answer was lost. They
// need MachineFixture.LoseExecution.
func (s *machineSuite) executionLostRows(t *testing.T) {
	lost := func(t *testing.T, m *machineMigration, what string) {
		t.Helper()
		_, err := m.target.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: m.dst.GetRef()})
		expectCode(t, err, codes.FailedPrecondition, what)
		expectReason(t, err, eristatus.ReasonExecutionStateLost, what)
		s.eventuallyMachine(t, m.target, m.dst, "the target whose VMM ended", func(got *machinev1alpha1.Machine) error {
			if got.GetExecutionState() != machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST {
				return fmt.Errorf("execution_state %v, want EXECUTION_STATE_LOST", got.GetExecutionState())
			}
			return nil
		})
	}
	received := func(t *testing.T) *machineMigration {
		t.Helper()
		if s.f.LoseExecution == nil {
			t.Skip("the fixture has no LoseExecution")
		}
		m := s.prepared(t)
		_, err := s.migrate(t, m.source, attemptReq(m, unique("attempt")))
		expectOK(t, err, "Migrate")
		if st := s.waitMigration(t, m.source, m.src); st.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
			t.Fatalf("migration ended %v (%s), want SUCCEEDED", st.GetPhase(), st.GetMessage())
		}
		return m
	}

	t.Run("a Promote of a received target whose VMM ended is EXECUTION_STATE_LOST, never a success", func(t *testing.T) {
		m := received(t)
		s.f.LoseExecution(t, m.dst.GetRef().GetId())
		for range 2 {
			lost(t, m, "Promote of a target whose VMM ended")
		}
	})

	t.Run("a repeated Promote of a promoted machine whose VMM ended since is EXECUTION_STATE_LOST", func(t *testing.T) {
		m := received(t)
		_, err := m.target.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: m.dst.GetRef()})
		expectOK(t, err, "Promote")
		_, err = m.target.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: m.dst.GetRef()})
		expectOK(t, err, "a repeated Promote of the running machine (idempotent)")
		s.f.LoseExecution(t, m.dst.GetRef().GetId())
		lost(t, m, "a repeated Promote after the VMM ended")
	})
}
