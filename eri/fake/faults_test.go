// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// TestHoldCallCompletesAfterItsCallerLeft: a held CreateMachine of x takes
// effect at its release although its caller gave up meanwhile; another
// machine's create is not held.
func TestHoldCallCompletesAfterItsCallerLeft(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := newMachineClient(t, f)
	release := f.HoldCall("CreateMachine", "x")
	defer release()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := c.CreateMachine(ctx, createMachine("x", "mx", 1, active, machinev1alpha1.Power_POWER_ON))
		done <- err
	}()
	select {
	case <-f.Holding("CreateMachine", "x"):
	case <-time.After(10 * time.Second):
		t.Fatal("the create of x was not held")
	}
	mustCreate(t, c, createMachine("y", "my", 1, active, machinev1alpha1.Power_POWER_ON))

	cancel()
	if err := <-done; status.Code(err) != codes.Canceled {
		t.Fatalf("the caller who gave up: %v", err)
	}
	if _, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "x"}); status.Code(err) != codes.NotFound {
		t.Fatalf("x exists before the release: %v", err)
	}
	release()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "x"}); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the released create of x never took effect")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestFailListMachinesAndPreload: ListMachines fails on demand, and lists
// a preloaded machine once it answers again.
func TestFailListMachinesAndPreload(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := newMachineClient(t, f)
	if err := f.Preload(createMachine("foreign", "mf", 1, active, machinev1alpha1.Power_POWER_ON)); err != nil {
		t.Fatal(err)
	}
	f.FailListMachines(status.Error(codes.Unavailable, "the VMM does not answer"))
	if _, err := c.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("ListMachines while failing: %v", err)
	}
	f.FailListMachines(nil)
	got, err := c.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{})
	if err != nil || len(got.GetMachines()) != 1 || got.GetMachines()[0].GetRef().GetId() != "foreign" {
		t.Fatalf("ListMachines: %v, %v", got, err)
	}
}

// TestHoldAck: with the acknowledgement held, a completed transfer leaves
// the target RECEIVED_PAUSED (the Complete forwarded) and the source
// RUNNING until Ack says SUCCEEDED, or FAILED with the transfer started.
func TestHoldAck(t *testing.T) {
	for _, succeeded := range []bool{true, false} {
		link := fake.NewMigrationLink()
		sf, tf := fake.NewMachineRuntime(), fake.NewMachineRuntime()
		sf.Link(link)
		tf.Link(link)
		source, tgt := newMachineClient(t, sf), newMachineClient(t, tf)
		src := createMachine("src", "m", 1, active, machinev1alpha1.Power_POWER_ON)
		dst := createMachine("dst", "m", 2, target, machinev1alpha1.Power_POWER_ON)
		mustCreate(t, source, src)
		mustCreate(t, tgt, dst)
		prep, err := tgt.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: dst.GetRef(), AttemptId: "a1"})
		if err != nil {
			t.Fatal(err)
		}
		endpoint := prep.GetEndpoint()
		link.HoldAck("a1")
		migrate(t, source, src.GetRef(), "a1", endpoint)
		for deadline := time.Now().Add(5 * time.Second); !link.CompleteForwarded("a1"); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the Complete was never forwarded")
			}
			getMachine(t, source, "src")
		}
		if got := getMachine(t, tgt, "dst").GetReceive().GetState(); got != machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED {
			t.Fatalf("the target is %v, want RECEIVED_PAUSED", got)
		}
		for range 3 {
			if got := getMachine(t, source, "src").GetMigration().GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
				t.Fatalf("unacknowledged, the source reports %v, want RUNNING", got)
			}
		}
		link.Ack("a1", succeeded)
		got := getMachine(t, source, "src").GetMigration()
		want := machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED
		if !succeeded {
			want = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED
		}
		if got.GetPhase() != want || !got.GetTransferStarted() {
			t.Fatalf("acknowledged (succeeded %v): %v, transfer started %v", succeeded, got.GetPhase(), got.GetTransferStarted())
		}
		if got := getMachine(t, tgt, "dst").GetReceive().GetState(); got != machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED {
			t.Fatalf("after the ack the target is %v, want RECEIVED_PAUSED", got)
		}
	}
}
