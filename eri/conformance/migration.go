// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"fmt"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The migration phases the attempt rows compare.
const (
	phaseRunning         = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING
	phaseSucceeded       = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED
	phaseFailed          = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED
	phaseCancelled       = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED
	phaseCancelRequested = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCEL_REQUESTED
)

// serializationRounds is how often the serialization row races a Migrate
// and a CancelMigration of one attempt.
const serializationRounds = 4

// migrationAttemptRows checks migration attempts and their durable
// cancellation (ERI MachineRuntime.Migrate and CancelMigration; [af]
// §4.22.1): one row per ordering of a Migrate and a CancelMigration of an
// attempt, and one racing them. Every MachineRuntime keeps its attempts'
// tombstones; the row that restarts the provider runs only against one
// that advertises eri.ectobase.dev/migration-durable-cancellation, with
// MachineFixture.Restart.
func (s *machineSuite) migrationAttemptRows(t *testing.T) {
	info, err := identityv1alpha1.NewIdentityClient(connect(t, s.f.Source, s.tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	expectOK(t, err, "GetInfo of Source")
	durable := info.GetCapabilities()[capability.MigrationDurableCancellation] == "true"

	t.Run("a Migrate without an attempt, or a CancelMigration without an attempt or endpoint, is INVALID_ARGUMENT", func(t *testing.T) {
		m := s.prepared(t)
		req := attemptReq(m, "")
		_, err := m.source.Migrate(t.Context(), req)
		expectCode(t, err, codes.InvalidArgument, "Migrate without attempt_id")
		for _, cancel := range []*machinev1alpha1.CancelMigrationRequest{
			{Ref: req.GetRef(), TargetEndpoint: m.endpoint},
			{Ref: req.GetRef(), AttemptId: unique("attempt")},
		} {
			_, err = m.source.CancelMigration(t.Context(), cancel)
			expectCode(t, err, codes.InvalidArgument, fmt.Sprintf("CancelMigration of attempt %q to %q", cancel.GetAttemptId(), cancel.GetTargetEndpoint()))
		}
		s.eventuallyMachine(t, m.source, m.src, "the source after refused requests", func(got *machinev1alpha1.Machine) error {
			if err := running(got); err != nil {
				return err
			}
			if got.GetMigration() != nil {
				return fmt.Errorf("the source reports a migration %v", got.GetMigration())
			}
			return nil
		})
	})

	t.Run("a CancelMigration before the Migrate of its attempt leaves a tombstone: the Migrate is refused CANCELLED, and the source runs on", func(t *testing.T) {
		m, attempt := s.prepared(t), unique("attempt")
		for range 2 {
			// The second call is the repeat after a lost answer.
			st, err := s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
			expectOK(t, err, "CancelMigration of an unknown attempt")
			expectPhase(t, st, phaseCancelled, "CancelMigration of an unknown attempt")
		}
		_, err := s.migrate(t, m.source, attemptReq(m, attempt))
		expectCode(t, err, codes.FailedPrecondition, "Migrate of a cancelled attempt")
		expectReason(t, err, eristatus.ReasonCancelled, "Migrate of a cancelled attempt")
		s.noTransfer(t, m, attempt)
		st, err := s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
		expectOK(t, err, "CancelMigration after the refused Migrate")
		expectPhase(t, st, phaseCancelled, "CancelMigration after the refused Migrate")
	})

	t.Run("a CancelMigration of a running attempt ends it CANCELLED with the source running, or SUCCEEDED, and a repeated one returns that outcome", func(t *testing.T) {
		m, attempt := s.prepared(t), unique("attempt")
		_, err := s.migrate(t, m.source, attemptReq(m, attempt))
		expectOK(t, err, "Migrate")
		st, err := s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
		expectOK(t, err, "CancelMigration of the running attempt")
		switch st.GetPhase() {
		case phaseCancelRequested, phaseCancelled, phaseSucceeded:
		default:
			t.Fatalf("CancelMigration of a running attempt = %v, want CANCEL_REQUESTED, CANCELLED or SUCCEEDED", st.GetPhase())
		}
		final := s.waitAttempt(t, m, attempt)
		switch final {
		case phaseCancelled:
			s.eventuallyMachine(t, m.source, m.src, "the source after its attempt was cancelled", running)
			_, err := s.migrate(t, m.source, attemptReq(m, attempt))
			expectReason(t, err, eristatus.ReasonCancelled, "Migrate of the cancelled attempt")
		case phaseSucceeded:
			if st.GetPhase() == phaseCancelled {
				t.Fatal("CancelMigration answered CANCELLED, and the attempt then SUCCEEDED")
			}
			t.Log("the transfer won before CancelMigration reached it")
		default:
			t.Fatalf("the cancelled attempt ended %v, want CANCELLED or SUCCEEDED", final)
		}
		for range 2 {
			st, err := s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
			expectOK(t, err, "repeated CancelMigration")
			expectPhase(t, st, final, "repeated CancelMigration (the established outcome)")
		}
	})

	t.Run("an attempt whose transfer won is SUCCEEDED for every later CancelMigration and Migrate", func(t *testing.T) {
		m, attempt := s.prepared(t), unique("attempt")
		_, err := s.migrate(t, m.source, attemptReq(m, attempt))
		expectOK(t, err, "Migrate")
		if final := s.waitAttempt(t, m, attempt); final != phaseSucceeded {
			t.Fatalf("the attempt ended %v, want SUCCEEDED", final)
		}
		for range 2 {
			st, err := s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
			expectOK(t, err, "CancelMigration after SUCCEEDED")
			expectPhase(t, st, phaseSucceeded, "CancelMigration after SUCCEEDED")
		}
		resp, err := s.migrate(t, m.source, attemptReq(m, attempt))
		expectOK(t, err, "repeated Migrate after SUCCEEDED")
		expectPhase(t, resp.GetMigration(), phaseSucceeded, "repeated Migrate after SUCCEEDED")
	})

	t.Run("a new attempt may follow a cancelled one, and leaves its tombstone in place", func(t *testing.T) {
		m, first, second := s.prepared(t), unique("attempt"), unique("attempt")
		_, err := s.cancelAttempt(t, m.source, m.src.GetRef(), first, m.endpoint)
		expectOK(t, err, "CancelMigration of the first attempt")
		resp, err := s.migrate(t, m.source, attemptReq(m, second))
		expectOK(t, err, "Migrate of a second attempt")
		if resp.GetMigration().GetAttemptId() != second {
			t.Fatalf("Migrate of the second attempt reports attempt %q, want %q", resp.GetMigration().GetAttemptId(), second)
		}
		if final := s.waitAttempt(t, m, second); final != phaseSucceeded {
			t.Fatalf("the second attempt ended %v, want SUCCEEDED", final)
		}
		st, err := s.cancelAttempt(t, m.source, m.src.GetRef(), first, m.endpoint)
		expectOK(t, err, "CancelMigration of the first attempt again")
		expectPhase(t, st, phaseCancelled, "the first attempt after the second")
	})

	t.Run("an attempt is bound to its machine and endpoint: a request naming it with another is CONFLICT", func(t *testing.T) {
		m, attempt := s.prepared(t), unique("attempt")
		_, err := s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
		expectOK(t, err, "CancelMigration")
		other := attemptReq(m, attempt)
		other.TargetEndpoint = m.endpoint + "-other"
		_, err = s.migrate(t, m.source, other)
		expectReason(t, err, eristatus.ReasonConflict, "Migrate of the attempt to another endpoint")
		_, err = s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, other.TargetEndpoint)
		expectReason(t, err, eristatus.ReasonConflict, "CancelMigration of the attempt with another endpoint")

		another := s.createReq(t, unique("m"), unique("machine"), 1, active)
		_, err = s.create(t, m.source, another)
		expectOK(t, err, "CreateMachine of another machine")
		s.eventuallyMachine(t, m.source, another, "another machine", running)
		_, err = s.migrate(t, m.source, &machinev1alpha1.MigrateRequest{Ref: another.GetRef(), TargetEndpoint: m.endpoint, AttemptId: attempt})
		expectReason(t, err, eristatus.ReasonConflict, "Migrate of the attempt from another machine")
		_, err = s.cancelAttempt(t, m.source, another.GetRef(), attempt, m.endpoint)
		expectReason(t, err, eristatus.ReasonConflict, "CancelMigration of the attempt on another machine")
	})

	t.Run("tombstones and terminal attempts survive a restart of the provider", func(t *testing.T) {
		if !durable {
			t.Skipf("Source does not advertise %s", capability.MigrationDurableCancellation)
		}
		if s.f.Restart == nil {
			t.Skip("the fixture has no Restart")
		}
		m, cancelled, won := s.prepared(t), unique("attempt"), unique("attempt")
		_, err := s.cancelAttempt(t, m.source, m.src.GetRef(), cancelled, m.endpoint)
		expectOK(t, err, "CancelMigration")
		_, err = s.migrate(t, m.source, attemptReq(m, won))
		expectOK(t, err, "Migrate of another attempt")
		if final := s.waitAttempt(t, m, won); final != phaseSucceeded {
			t.Fatalf("the attempt ended %v, want SUCCEEDED", final)
		}
		s.f.Restart(t)
		source := s.source(t)
		_, err = source.Migrate(t.Context(), attemptReq(m, cancelled))
		expectReason(t, err, eristatus.ReasonCancelled, "Migrate of the cancelled attempt after a restart")
		st, err := s.cancelAttempt(t, source, m.src.GetRef(), cancelled, m.endpoint)
		expectOK(t, err, "CancelMigration of the cancelled attempt after a restart")
		expectPhase(t, st, phaseCancelled, "the cancelled attempt after a restart")
		st, err = s.cancelAttempt(t, source, m.src.GetRef(), won, m.endpoint)
		expectOK(t, err, "CancelMigration of the attempt that won, after a restart")
		expectPhase(t, st, phaseSucceeded, "the attempt that won, after a restart")
	})

	t.Run("a Migrate and a CancelMigration of one attempt serialize: an acknowledged CANCELLED never leaves a started transfer", func(t *testing.T) {
		for range serializationRounds {
			m := s.prepared(t)
			attempt := m.attempt
			var (
				wg        sync.WaitGroup
				cancelled *machinev1alpha1.MigrationStatus
				cancelErr error
			)
			req := attemptReq(m, attempt)
			cleanupAttempt(t, s.tm, m.source, req)
			wg.Go(func() { _, _ = m.source.Migrate(t.Context(), req) })
			wg.Go(func() {
				var resp *machinev1alpha1.CancelMigrationResponse
				resp, cancelErr = m.source.CancelMigration(t.Context(), &machinev1alpha1.CancelMigrationRequest{Ref: req.GetRef(), AttemptId: attempt, TargetEndpoint: m.endpoint})
				cancelled = resp.GetMigration()
			})
			wg.Wait()
			expectOK(t, cancelErr, "CancelMigration racing the Migrate")
			if cancelled.GetPhase() != phaseCancelled {
				// The transfer started first: the cancel's outcome is the
				// transfer's, which the running-attempt row checks.
				s.waitAttempt(t, m, attempt)
				continue
			}
			s.noTransfer(t, m, attempt)
			st, err := s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
			expectOK(t, err, "repeated CancelMigration")
			expectPhase(t, st, phaseCancelled, "the acknowledged cancellation")
		}
	})
}

// attemptReq is the Migrate of m's source to its endpoint as attempt.
func attemptReq(m *machineMigration, attempt string) *machinev1alpha1.MigrateRequest {
	return &machinev1alpha1.MigrateRequest{Ref: proto.CloneOf(m.src.GetRef()), TargetEndpoint: m.endpoint, AttemptId: attempt}
}

// cancelAttempt runs CancelMigration of attempt to endpoint on c, and
// returns the attempt's outcome.
func (s *machineSuite) cancelAttempt(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, attempt, endpoint string) (*machinev1alpha1.MigrationStatus, error) {
	resp, err := c.CancelMigration(t.Context(), &machinev1alpha1.CancelMigrationRequest{Ref: ref, AttemptId: attempt, TargetEndpoint: endpoint})
	if err != nil {
		return nil, err
	}
	if got := resp.GetMigration().GetAttemptId(); got != attempt {
		t.Fatalf("CancelMigration of attempt %s answers for attempt %q", attempt, got)
	}
	return resp.GetMigration(), nil
}

// waitAttempt waits for m's attempt to reach a terminal phase, as
// CancelMigration (idempotent) reports it, and returns the phase.
func (s *machineSuite) waitAttempt(t *testing.T, m *machineMigration, attempt string) machinev1alpha1.MigrationPhase {
	t.Helper()
	var phase machinev1alpha1.MigrationPhase
	tm := s.tm
	tm.eventually = s.tm.migration
	eventually(t, tm, "attempt "+attempt+" ending", func() error {
		got, err := m.source.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: m.src.GetRef().GetId()})
		if err != nil {
			return err
		}
		st := got.GetMachine().GetMigration()
		if st.GetAttemptId() != attempt {
			return fmt.Errorf("GetMachine reports the migration of attempt %q, want %q", st.GetAttemptId(), attempt)
		}
		switch phase = st.GetPhase(); phase {
		case phaseSucceeded, phaseFailed, phaseCancelled:
			return nil
		}
		return fmt.Errorf("attempt %s is %v", attempt, phase)
	})
	return phase
}

// noTransfer checks that m's source runs, and runs no migration of
// attempt, and that its target did not receive it: a cancelled attempt never transferred it.
func (s *machineSuite) noTransfer(t *testing.T, m *machineMigration, attempt string) {
	t.Helper()
	s.eventuallyMachine(t, m.source, m.src, "the source of a cancelled attempt", func(got *machinev1alpha1.Machine) error {
		if err := running(got); err != nil {
			return err
		}
		if st := got.GetMigration(); st.GetAttemptId() == attempt && st.GetPhase() != phaseCancelled {
			return fmt.Errorf("the cancelled attempt %s is %v", attempt, st.GetPhase())
		}
		return nil
	})
	s.notReceived(t, m, attempt)
}

// expectPhase fails the test unless st has phase want.
func expectPhase(t *testing.T, st *machinev1alpha1.MigrationStatus, want machinev1alpha1.MigrationPhase, what string) {
	t.Helper()
	if st.GetPhase() != want {
		t.Fatalf("%s: phase %v (%s), want %v", what, st.GetPhase(), st.GetMessage(), want)
	}
}
