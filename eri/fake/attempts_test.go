// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// TestMachineRuntimeConformanceSlowCancel runs the suite against fakes whose
// cancelled transfers stop only a while later, as a real transfer does:
// CancelMigration answers CANCEL_REQUESTED meanwhile, and the attempt ends
// CANCELLED, or SUCCEEDED where its transfer won.
func TestMachineRuntimeConformanceSlowCancel(t *testing.T) {
	newHost := func() *fake.MachineRuntime {
		f := fake.NewMachineRuntime()
		f.StateDelay, f.CancelDelay = 100*time.Millisecond, 50*time.Millisecond
		return f
	}
	source, target := newHost(), newHost()
	conformance.MachineRuntime(t, conformance.MachineFixture{
		Source:       dialer(fake.Serve(t, source.Register)),
		Target:       dialer(fake.Serve(t, target.Register)),
		Restart:      func(*testing.T) { source.Restart() },
		Eventually:   5 * time.Second,
		PollInterval: 10 * time.Millisecond,
	})
	expectClean(t, source, target)
}

// cancelReq is the CancelMigration of attempt of src to endpoint.
func cancelReq(src *machinev1alpha1.CreateMachineRequest, attempt, endpoint string) *machinev1alpha1.CancelMigrationRequest {
	return &machinev1alpha1.CancelMigrationRequest{Ref: src.GetRef(), AttemptId: attempt, TargetEndpoint: endpoint}
}

// A slow cancel answers CANCEL_REQUESTED until the transfer stops; one the
// transfer beats ends SUCCEEDED, and every later cancel says so.
func TestMachineRuntimeCancelDelay(t *testing.T) {
	for _, tc := range []struct {
		name               string
		transfer, cancel   time.Duration
		want               machinev1alpha1.MigrationPhase
		wantTransferStarts bool
	}{
		{"the cancel stops the transfer", time.Hour, 20 * time.Millisecond, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED, false},
		{"the transfer wins", 20 * time.Millisecond, time.Hour, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fake.NewMachineRuntime()
			f.StateDelay, f.CancelDelay = tc.transfer, tc.cancel
			source, tgt := newMachineClient(t, f), newMachineClient(t, nil)
			src, _, endpoint := migrationPair(t, source, tgt)
			migrate(t, source, src.GetRef(), "a1", endpoint)
			resp, err := source.CancelMigration(t.Context(), cancelReq(src, "a1", endpoint))
			if err != nil {
				t.Fatal(err)
			}
			if got := resp.GetMigration().GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCEL_REQUESTED {
				t.Fatalf("CancelMigration of a slow transfer = %v, want CANCEL_REQUESTED", got)
			}
			time.Sleep(50 * time.Millisecond)
			for range 2 {
				resp, err := source.CancelMigration(t.Context(), cancelReq(src, "a1", endpoint))
				if err != nil {
					t.Fatal(err)
				}
				if got := resp.GetMigration(); got.GetPhase() != tc.want || got.GetTransferStarted() != tc.wantTransferStarts || got.GetAttemptId() != "a1" {
					t.Fatalf("CancelMigration later = %v (transfer started %v, attempt %q), want %v (%v, a1)", got.GetPhase(), got.GetTransferStarted(), got.GetAttemptId(), tc.want, tc.wantTransferStarts)
				}
			}
		})
	}
}

// A dropped answer is lost after the call took effect: the repeat returns
// the established outcome.
func TestMachineRuntimeDropAnswers(t *testing.T) {
	f := fake.NewMachineRuntime()
	f.MigrationHook = func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes }
	source, tgt := newMachineClient(t, f), newMachineClient(t, nil)
	src, _, endpoint := migrationPair(t, source, tgt)

	f.DropAnswers("Migrate", 1)
	_, err := source.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: endpoint, AttemptId: "a1"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("a Migrate whose answer is lost: got %v, want UNAVAILABLE", err)
	}
	if got := getMachine(t, source, "src").GetMigration(); got.GetAttemptId() != "a1" || got.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
		t.Fatalf("after the lost answer the source reports %v, want attempt a1 RUNNING", got)
	}
	f.DropAnswers("CancelMigration", 1)
	if _, err := source.CancelMigration(t.Context(), cancelReq(src, "a1", endpoint)); status.Code(err) != codes.Unavailable {
		t.Fatalf("a CancelMigration whose answer is lost: got %v, want UNAVAILABLE", err)
	}
	resp, err := source.CancelMigration(t.Context(), cancelReq(src, "a1", endpoint))
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetMigration().GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED {
		t.Fatalf("the repeated CancelMigration = %v, want the established CANCELLED", got)
	}
}

// A held Migrate takes effect once released, though its caller gave up: a
// cancel acknowledged before then refuses it, and the source runs on.
func TestMachineRuntimeHoldMigrate(t *testing.T) {
	f := fake.NewMachineRuntime()
	source, tgt := newMachineClient(t, f), newMachineClient(t, nil)
	src, _, endpoint := migrationPair(t, source, tgt)

	release := f.HoldMigrate()
	var (
		wg  sync.WaitGroup
		err error
	)
	wg.Go(func() {
		_, err = source.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: endpoint, AttemptId: "a1"})
	})
	time.Sleep(20 * time.Millisecond)
	if _, err := source.CancelMigration(t.Context(), cancelReq(src, "a1", endpoint)); err != nil {
		t.Fatal(err)
	}
	release()
	wg.Wait()
	if eristatus.Reason(err) != eristatus.ReasonCancelled {
		t.Fatalf("the held Migrate after the cancel: got %v, want CANCELLED", err)
	}
	if m := getMachine(t, source, "src"); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING || m.GetMigration() != nil {
		t.Fatalf("the source is %v with migration %v, want RUNNING with none", m.GetState(), m.GetMigration())
	}
}

// Tombstones survive Restart and go only with their machine: DeleteMachine
// retires the source epoch.
func TestMachineRuntimeTombstoneLifetime(t *testing.T) {
	f := fake.NewMachineRuntime()
	source, tgt := newMachineClient(t, f), newMachineClient(t, nil)
	src, _, endpoint := migrationPair(t, source, tgt)
	if _, err := source.CancelMigration(t.Context(), cancelReq(src, "a1", endpoint)); err != nil {
		t.Fatal(err)
	}
	f.Restart()
	migrateReq := &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: endpoint, AttemptId: "a1"}
	if _, err := source.Migrate(t.Context(), migrateReq); eristatus.Reason(err) != eristatus.ReasonCancelled {
		t.Fatalf("Migrate of the cancelled attempt after Restart: got %v, want CANCELLED", err)
	}
	other := createMachine("other", "m2", 1, active, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, source, other)
	if _, err := source.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: other.GetRef(), TargetEndpoint: endpoint, AttemptId: "a1"}); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Migrate of another machine's attempt: got %v, want CONFLICT", err)
	}
	if _, err := source.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: src.GetRef()}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: other.GetRef(), TargetEndpoint: endpoint, AttemptId: "a1"}); err != nil {
		t.Fatalf("Migrate of the attempt id once its machine is deleted: %v", err)
	}
}

// A target whose VM dies around its Promote: before it, the Promote is
// EXECUTION_STATE_LOST; after it, a repeated Promote (its first answer lost)
// is. GetMachine reports the loss either way.
func TestMachineRuntimePromoteHook(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault fake.PromoteFault
	}{{"the VM dies before the Promote", fake.PromoteLostBefore}, {"the VM dies after the Promote, its answer lost", fake.PromoteLostAfter}} {
		t.Run(tc.name, func(t *testing.T) {
			f := fake.NewMachineRuntime()
			source, tgt := newMachineClient(t, nil), newMachineClient(t, f)
			src, dst, endpoint := migrationPair(t, source, tgt)
			migrate(t, source, src.GetRef(), "a1", endpoint)
			f.SetPromoteHook(func(*machinev1alpha1.MachineRef) fake.PromoteFault { return tc.fault })
			if tc.fault == fake.PromoteLostAfter {
				f.DropAnswers("Promote", 1)
				if _, err := tgt.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()}); status.Code(err) != codes.Unavailable {
					t.Fatalf("the Promote whose answer is lost: %v", err)
				}
				f.SetPromoteHook(nil)
			}
			_, err := tgt.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()})
			if eristatus.Reason(err) != eristatus.ReasonExecutionStateLost {
				t.Fatalf("Promote: %v, want EXECUTION_STATE_LOST", err)
			}
			if m := getMachine(t, tgt, "dst"); m.GetExecutionState() != machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST ||
				m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
				t.Fatalf("the target is %v, execution state %v, want TERMINATED and LOST", m.GetState(), m.GetExecutionState())
			}
		})
	}
}
