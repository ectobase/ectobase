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
