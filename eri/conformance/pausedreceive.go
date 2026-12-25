// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The receive states the paused-receive rows compare.
const (
	receivedPaused = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED
	promoting      = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTING
	promotedState  = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTED
	receiveLost    = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_LOST
)

// pausedReceiveRows check paused receive (ERI MachineRuntime.Promote,
// "Paused receive"; [af] §4.22.2): one row per MUST of its requirement
// table and per row of its repeated-Promote table that the ERI can
// observe. They run only against a Target advertising
// eri.ectobase.dev/migration-paused-receive; the rows that need the
// fixture's hooks into the host are skipped without them.
func (s *machineSuite) pausedReceiveRows(t *testing.T) {
	skip := func(t *testing.T) {
		t.Helper()
		if !s.pausedReceive {
			t.Skipf("Target does not advertise %s", capability.MigrationPausedReceive)
		}
	}

	t.Run("a received target is PAUSED from the source's SUCCEEDED on, reports its attempt RECEIVED_PAUSED, and executes nothing", func(t *testing.T) {
		skip(t)
		m := s.received(t)
		// The paused completion is persisted before the reception is
		// acknowledged: the target shows it at once, not eventually.
		got, err := m.target.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: m.dst.GetRef().GetId()})
		expectOK(t, err, "GetMachine of the received target")
		if err := pausedAs(receivedPaused, m.attempt)(got.GetMachine()); err != nil {
			t.Fatalf("right after the source's SUCCEEDED: %v", err)
		}
		s.notExecuting(t, m, "the received target")
	})

	t.Run("observing, listing and restarting the provider never resume a received target", func(t *testing.T) {
		skip(t)
		m := s.received(t)
		for range 3 {
			_, err := m.target.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: m.dst.GetRef().GetId()})
			expectOK(t, err, "GetMachine")
			_, err = m.target.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{})
			expectOK(t, err, "ListMachines")
		}
		s.stillPaused(t, m, receivedPaused, "after GetMachine and ListMachines")
		if s.f.RestartTarget != nil {
			s.f.RestartTarget(t)
			m.target = s.target(t)
			s.stillPaused(t, m, receivedPaused, "after a restart of the provider")
		}
	})

	t.Run("UpdatePower of a received target is PROMOTION_REQUIRED, either value, and it stays paused", func(t *testing.T) {
		skip(t)
		m := s.received(t)
		for _, p := range []machinev1alpha1.Power{machinev1alpha1.Power_POWER_ON, machinev1alpha1.Power_POWER_OFF} {
			_, err := m.target.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: m.dst.GetRef(), Power: p})
			expectCode(t, err, codes.FailedPrecondition, "UpdatePower "+p.String()+" of a received target")
			expectReason(t, err, eristatus.ReasonPromotionRequired, "UpdatePower "+p.String()+" of a received target")
		}
		s.stillPaused(t, m, receivedPaused, "after UpdatePower")
	})

	t.Run("Promote is validated by attempt, machine id, Machine UID and epoch; a mismatch is refused and resumes nothing", func(t *testing.T) {
		skip(t)
		m := s.received(t)
		ref := m.dst.GetRef()
		with := func(change func(*machinev1alpha1.PromoteRequest)) *machinev1alpha1.PromoteRequest {
			req := promoteReq(m)
			change(req)
			return req
		}
		_, err := m.target.Promote(t.Context(), with(func(r *machinev1alpha1.PromoteRequest) { r.AttemptId = "" }))
		expectCode(t, err, codes.InvalidArgument, "Promote without attempt_id")
		_, err = m.target.Promote(t.Context(), with(func(r *machinev1alpha1.PromoteRequest) { r.AttemptId = unique("attempt") }))
		expectReason(t, err, eristatus.ReasonConflict, "Promote naming another attempt")
		for what, req := range map[string]*machinev1alpha1.PromoteRequest{
			"another Machine UID": with(func(r *machinev1alpha1.PromoteRequest) { r.Ref.MachineId = unique("machine") }),
			"another epoch":       with(func(r *machinev1alpha1.PromoteRequest) { r.Ref.Epoch = ref.GetEpoch() + 1 }),
			"another machine id":  with(func(r *machinev1alpha1.PromoteRequest) { r.Ref.Id = unique("m") }),
		} {
			if _, err := m.target.Promote(t.Context(), req); err == nil {
				t.Fatalf("Promote naming %s succeeded; it must be refused", what)
			}
		}
		s.stillPaused(t, m, receivedPaused, "after the refused Promotes")
	})

	t.Run("Promote resumes a received target once; a repeated Promote confirms it without a second resume", func(t *testing.T) {
		skip(t)
		m := s.received(t)
		for i := range 3 {
			resp, err := m.target.Promote(t.Context(), promoteReq(m))
			expectOK(t, err, fmt.Sprintf("Promote #%d", i+1))
			if got := resp.GetMachine().GetMode(); got != active {
				t.Fatalf("Promote #%d: mode %v, want %v", i+1, got, active)
			}
		}
		s.eventuallyMachine(t, m.target, m.dst, "the promoted target", func(got *machinev1alpha1.Machine) error {
			if err := running(got); err != nil {
				return err
			}
			if r := got.GetReceive(); r.GetState() != promotedState || r.GetAttemptId() != m.attempt {
				return fmt.Errorf("receive %v of attempt %q, want PROMOTED of %q", r.GetState(), r.GetAttemptId(), m.attempt)
			}
			return nil
		})
		s.resumedOnce(t, m)
	})

	t.Run("DeleteMachine discards a received target without resuming it; a later Promote is never a success", func(t *testing.T) {
		skip(t)
		m := s.received(t)
		s.notExecuting(t, m, "the received target")
		_, err := m.target.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: m.dst.GetRef()})
		expectOK(t, err, "DeleteMachine of the received target")
		_, err = m.target.Promote(t.Context(), promoteReq(m))
		expectReason(t, err, eristatus.ReasonExecutionStateLost, "Promote of a discarded target")
	})

	t.Run("a provider that crashed before the resume resumes nothing until the next Promote, which resumes once", func(t *testing.T) {
		skip(t)
		if s.f.CrashPromote == nil {
			t.Skip("the fixture has no CrashPromote")
		}
		m := s.received(t)
		s.f.CrashPromote(t, m.dst.GetRef().GetId(), false)
		if _, err := m.target.Promote(t.Context(), promoteReq(m)); err == nil {
			t.Fatal("the Promote the provider crashed in succeeded")
		}
		s.stillPaused(t, m, promoting, "after the crash before the resume")
		if s.f.RestartTarget != nil {
			s.f.RestartTarget(t)
			m.target = s.target(t)
			s.stillPaused(t, m, promoting, "after a restart in PROMOTING")
		}
		_, err := m.target.Promote(t.Context(), promoteReq(m))
		expectOK(t, err, "the Promote after the crash")
		s.resumedOnce(t, m)
	})

	t.Run("a provider that crashed after the resume confirms the promotion on the repeat, without a second resume", func(t *testing.T) {
		skip(t)
		if s.f.CrashPromote == nil {
			t.Skip("the fixture has no CrashPromote")
		}
		m := s.received(t)
		s.f.CrashPromote(t, m.dst.GetRef().GetId(), true)
		if _, err := m.target.Promote(t.Context(), promoteReq(m)); err == nil {
			t.Fatal("the Promote the provider crashed in succeeded")
		}
		got, err := m.target.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: m.dst.GetRef().GetId()})
		expectOK(t, err, "GetMachine after the crash")
		if r := got.GetMachine().GetReceive(); r.GetState() != promoting {
			t.Fatalf("after the crash after the resume: receive %v, want PROMOTING", r.GetState())
		}
		_, err = m.target.Promote(t.Context(), promoteReq(m))
		expectOK(t, err, "the repeated Promote")
		s.resumedOnce(t, m)
	})

	t.Run("a Promote while the VMM does not answer is UNAVAILABLE, never a success or a loss", func(t *testing.T) {
		skip(t)
		if s.f.HangVMM == nil {
			t.Skip("the fixture has no HangVMM")
		}
		m := s.received(t)
		s.f.HangVMM(t, m.dst.GetRef().GetId(), true)
		_, err := m.target.Promote(t.Context(), promoteReq(m))
		expectCode(t, err, codes.Unavailable, "Promote while the VMM hangs")
		s.f.HangVMM(t, m.dst.GetRef().GetId(), false)
		_, err = m.target.Promote(t.Context(), promoteReq(m))
		expectOK(t, err, "Promote once the VMM answers")
		s.resumedOnce(t, m)
	})

	t.Run("a received target whose VMM ended reports receive state LOST, and its Promote EXECUTION_STATE_LOST", func(t *testing.T) {
		skip(t)
		if s.f.LoseExecution == nil {
			t.Skip("the fixture has no LoseExecution")
		}
		m := s.received(t)
		s.f.LoseExecution(t, m.dst.GetRef().GetId())
		s.eventuallyMachine(t, m.target, m.dst, "the target whose VMM ended", func(got *machinev1alpha1.Machine) error {
			if r := got.GetReceive(); r.GetState() != receiveLost {
				return fmt.Errorf("receive %v, want LOST", r.GetState())
			}
			if got.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
				return fmt.Errorf("state %v, want TERMINATED", got.GetState())
			}
			return nil
		})
		for range 2 {
			_, err := m.target.Promote(t.Context(), promoteReq(m))
			expectReason(t, err, eristatus.ReasonExecutionStateLost, "Promote of a lost received target")
		}
	})
}

// notReceived checks that m's target has no guest of attempt to go on with, as the source
// says that it never handed the machine over (MIGRATION_PHASE_FAILED without
// transfer_started, or MIGRATION_PHASE_CANCELLED) and may go on itself. A runtime without
// paused receive does not say what it received.
func (s *machineSuite) notReceived(t *testing.T, m *machineMigration, attempt string) {
	t.Helper()
	if !s.pausedReceive {
		return
	}
	got, err := m.target.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: m.dst.GetRef().GetId()})
	expectOK(t, err, "GetMachine of the target")
	switch r := got.GetMachine().GetReceive(); r.GetState() {
	case receivedPaused, promoting, promotedState:
		if r.GetAttemptId() == attempt {
			t.Fatalf("the target is %v of attempt %s, whose source says that it never handed the machine over", r.GetState(), attempt)
		}
	}
	if _, err := m.target.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: proto.CloneOf(m.dst.GetRef()), AttemptId: attempt}); err == nil {
		t.Fatalf("Promote of attempt %s succeeded, whose source says that it never handed the machine over", attempt)
	}
	s.notExecuting(t, m, "the target of attempt "+attempt)
}

// received prepares a migration, runs its attempt to SUCCEEDED, and
// returns it with its target received.
func (s *machineSuite) received(t *testing.T) *machineMigration {
	t.Helper()
	m := s.prepared(t)
	_, err := s.migrate(t, m.source, attemptReq(m, m.attempt))
	expectOK(t, err, "Migrate")
	if st := s.waitMigration(t, m.source, m.src); st.GetPhase() != phaseSucceeded {
		t.Fatalf("migration ended %v (%s), want SUCCEEDED", st.GetPhase(), st.GetMessage())
	}
	return m
}

// pausedAs checks a received target: PAUSED, receive state want of attempt.
func pausedAs(want machinev1alpha1.MigrationReceiveState, attempt string) func(*machinev1alpha1.Machine) error {
	return func(got *machinev1alpha1.Machine) error {
		if got.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_PAUSED {
			return fmt.Errorf("machine is %v, want PAUSED", got.GetState())
		}
		if r := got.GetReceive(); r.GetState() != want || r.GetAttemptId() != attempt {
			return fmt.Errorf("receive %v of attempt %q, want %v of %q", r.GetState(), r.GetAttemptId(), want, attempt)
		}
		return nil
	}
}

// stillPaused checks that m's target is still paused in receive state want
// and executes nothing.
func (s *machineSuite) stillPaused(t *testing.T, m *machineMigration, want machinev1alpha1.MigrationReceiveState, when string) {
	t.Helper()
	got, err := m.target.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: m.dst.GetRef().GetId()})
	expectOK(t, err, "GetMachine "+when)
	if err := pausedAs(want, m.attempt)(got.GetMachine()); err != nil {
		t.Fatalf("%s: %v", when, err)
	}
	s.notExecuting(t, m, "the target "+when)
}

// notExecuting checks, with the fixture's Executes, that m's target
// executes nothing.
func (s *machineSuite) notExecuting(t *testing.T, m *machineMigration, what string) {
	t.Helper()
	if s.f.Executes != nil && s.f.Executes(t, m.dst.GetRef().GetId()) {
		t.Fatalf("%s executes before its Promote", what)
	}
}

// resumedOnce checks, with the fixture's Resumes and Executes, that m's
// promoted target was resumed exactly once and executes.
func (s *machineSuite) resumedOnce(t *testing.T, m *machineMigration) {
	t.Helper()
	id := m.dst.GetRef().GetId()
	if s.f.Resumes != nil {
		if n := s.f.Resumes(t, id); n != 1 {
			t.Fatalf("the provider resumed the promoted target %d times, want once", n)
		}
	}
	if s.f.Executes != nil && !s.f.Executes(t, id) {
		t.Fatal("the promoted target does not execute")
	}
}
