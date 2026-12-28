// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"context"
	"strings"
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

// Every method DropAnswers takes: the call took effect, its caller saw
// UNAVAILABLE, and the repeated call is answered.
func TestMachineRuntimeDropsEveryAnswer(t *testing.T) {
	ref := &machinev1alpha1.MachineRef{Id: "vm", MachineId: "m", Epoch: 1}
	nic, volume := &machinev1alpha1.Interface{Name: "eth0", AttachmentId: "n1"}, &machinev1alpha1.Volume{Name: "data", AttachmentId: "v1"}
	endpoint := ""
	type clients struct {
		source, target machinev1alpha1.MachineRuntimeClient
	}
	create := func(t *testing.T, c clients) {
		mustCreate(t, c.source, createMachine("vm", "m", 1, active, machinev1alpha1.Power_POWER_ON))
	}
	pair := func(t *testing.T, c clients) { _, _, endpoint = migrationPair(t, c.source, c.target) }
	started := func(t *testing.T, c clients) {
		pair(t, c)
		migrate(t, c.source, &machinev1alpha1.MachineRef{Id: "src", MachineId: "m", Epoch: 1}, "a1", endpoint)
	}
	src, dst := &machinev1alpha1.MachineRef{Id: "src", MachineId: "m", Epoch: 1}, &machinev1alpha1.MachineRef{Id: "dst", MachineId: "m", Epoch: 2}
	machine := func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, id string) *machinev1alpha1.Machine {
		resp, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: id})
		if status.Code(err) == codes.NotFound {
			return nil
		}
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetMachine()
	}
	cases := map[string]struct {
		before func(*testing.T, clients)
		call   func(context.Context, clients) error
		// effect is nil for a call whose effect the fake does not show.
		effect func(*testing.T, clients) bool
	}{
		"CreateMachine": {nil, func(ctx context.Context, c clients) error {
			_, err := c.source.CreateMachine(ctx, createMachine("vm", "m", 1, active, machinev1alpha1.Power_POWER_ON))
			return err
		}, func(t *testing.T, c clients) bool { return machine(t, c.source, "vm") != nil }},
		"DeleteMachine": {create, func(ctx context.Context, c clients) error {
			_, err := c.source.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: ref})
			return err
		}, func(t *testing.T, c clients) bool { return machine(t, c.source, "vm") == nil }},
		"UpdatePower": {create, func(ctx context.Context, c clients) error {
			_, err := c.source.UpdatePower(ctx, &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: machinev1alpha1.Power_POWER_OFF, Generation: 2})
			return err
		}, func(t *testing.T, c clients) bool {
			return machine(t, c.source, "vm").GetState() == machinev1alpha1.MachineState_MACHINE_STATE_STOPPED
		}},
		"AttachInterface": {create, func(ctx context.Context, c clients) error {
			_, err := c.source.AttachInterface(ctx, &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: nic})
			return err
		}, func(t *testing.T, c clients) bool { return len(machine(t, c.source, "vm").GetInterfaces()) == 1 }},
		"DetachInterface": {func(t *testing.T, c clients) {
			create(t, c)
			if _, err := c.source.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: nic}); err != nil {
				t.Fatal(err)
			}
		}, func(ctx context.Context, c clients) error {
			_, err := c.source.DetachInterface(ctx, &machinev1alpha1.DetachInterfaceRequest{Ref: ref, Name: "eth0", AttachmentId: "n1"})
			return err
		}, func(t *testing.T, c clients) bool { return len(machine(t, c.source, "vm").GetInterfaces()) == 0 }},
		"AttachVolume": {create, func(ctx context.Context, c clients) error {
			_, err := c.source.AttachVolume(ctx, &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: volume, Order: 1})
			return err
		}, func(t *testing.T, c clients) bool { return len(machine(t, c.source, "vm").GetVolumes()) == 1 }},
		"DetachVolume": {func(t *testing.T, c clients) {
			create(t, c)
			if _, err := c.source.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: volume, Order: 1}); err != nil {
				t.Fatal(err)
			}
		}, func(ctx context.Context, c clients) error {
			_, err := c.source.DetachVolume(ctx, &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: "data", AttachmentId: "v1", Order: 2})
			return err
		}, func(t *testing.T, c clients) bool { return len(machine(t, c.source, "vm").GetVolumes()) == 0 }},
		"PrepareMigration": {pair, func(ctx context.Context, c clients) error {
			_, err := c.target.PrepareMigration(ctx, &machinev1alpha1.PrepareMigrationRequest{Ref: dst})
			return err
		}, nil},
		"Migrate": {pair, func(ctx context.Context, c clients) error {
			_, err := c.source.Migrate(ctx, &machinev1alpha1.MigrateRequest{Ref: src, TargetEndpoint: endpoint, AttemptId: "a1"})
			return err
		}, func(t *testing.T, c clients) bool {
			return machine(t, c.source, "src").GetMigration().GetAttemptId() == "a1"
		}},
		"CancelMigration": {started, func(ctx context.Context, c clients) error {
			_, err := c.source.CancelMigration(ctx, &machinev1alpha1.CancelMigrationRequest{Ref: src, TargetEndpoint: endpoint, AttemptId: "a1"})
			return err
		}, func(t *testing.T, c clients) bool {
			return machine(t, c.source, "src").GetMigration().GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED
		}},
		"Promote": {pair, func(ctx context.Context, c clients) error {
			_, err := c.target.Promote(ctx, &machinev1alpha1.PromoteRequest{Ref: dst})
			return err
		}, func(t *testing.T, c clients) bool {
			return machine(t, c.target, "dst").GetState() == machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
		}},
	}
	for _, method := range fake.DroppableAnswers {
		t.Run(method, func(t *testing.T) {
			tc, ok := cases[method]
			if !ok {
				t.Fatal("no case for it")
			}
			source, target := fake.NewMachineRuntime(), fake.NewMachineRuntime()
			source.MigrationHook = func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes }
			c := clients{newMachineClient(t, source), newMachineClient(t, target)}
			if tc.before != nil {
				tc.before(t, c)
			}
			if tc.effect != nil && tc.effect(t, c) {
				t.Fatal("the effect shows before the call")
			}
			source.DropAnswers(method, 1)
			target.DropAnswers(method, 1)
			if err := tc.call(t.Context(), c); status.Code(err) != codes.Unavailable {
				t.Fatalf("the call whose answer is lost: got %v, want UNAVAILABLE", err)
			}
			if tc.effect != nil && !tc.effect(t, c) {
				t.Fatal("the call took no effect")
			}
			if err := tc.call(t.Context(), c); err != nil {
				t.Fatalf("the repeated call: %v", err)
			}
		})
	}

	defer func() {
		if r := recover(); r == nil || !strings.Contains(r.(string), "CreateMachine") {
			t.Errorf("DropAnswers of a method it does not take: %v, want a panic with those it takes", r)
		}
	}()
	fake.NewMachineRuntime().DropAnswers("GetMachine", 1)
}
