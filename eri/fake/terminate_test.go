// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// A terminated machine reads TERMINATED, as a host reports one whose VM
// died: it is never powered on again, and powering it off changes nothing.
func TestMachineRuntimeTerminated(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := newMachineClient(t, f)
	req := createMachine("a", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, c, req)

	if f.SetTerminated("nope", true) {
		t.Fatal("SetTerminated of a machine the fake does not have reported true")
	}
	if !f.SetTerminated("a", true) {
		t.Fatal("SetTerminated reported false")
	}
	if m := getMachine(t, c, "a"); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED || m.GetPower() != machinev1alpha1.Power_POWER_OFF {
		t.Fatalf("terminated machine is %v with power %v, want TERMINATED, observed off", m.GetState(), m.GetPower())
	}
	_, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: req.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("UpdatePower(ON) of a terminated machine: %v, want FailedPrecondition", err)
	}
	off, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: req.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
	if err != nil {
		t.Fatalf("UpdatePower(OFF) of a terminated machine: %v", err)
	}
	if got := off.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
		t.Fatalf("after UpdatePower(OFF) the machine is %v, want TERMINATED", got)
	}

	f.SetTerminated("a", false)
	if m := getMachine(t, c, "a"); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_STOPPED {
		t.Fatalf("a machine put back is %v, want STOPPED: it was last asked to power off", m.GetState())
	}
}

// A create hook refuses a new machine before anything is created or
// acquired; a repeated CreateMachine of an existing machine never asks it.
func TestMachineRuntimeCreateHook(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := newMachineClient(t, f)
	existing := createMachine("a", "m-a", 1, active, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, c, existing)
	asked := 0
	f.SetCreateHook(func(ref *machinev1alpha1.MachineRef) error {
		asked++
		return eristatus.InsufficientCapacity("no room for %s", ref.GetId())
	})

	_, err := c.CreateMachine(t.Context(), createMachine("b", "m-b", 1, active, machinev1alpha1.Power_POWER_ON))
	if eristatus.Reason(err) != eristatus.ReasonInsufficientCapacity || status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("CreateMachine refused by the hook: %v", err)
	}
	if _, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "b"}); status.Code(err) != codes.NotFound {
		t.Fatalf("a refused machine exists: %v", err)
	}
	mustCreate(t, c, existing)
	if asked != 1 {
		t.Fatalf("the hook was asked %d times, want once: never for an existing machine", asked)
	}

	f.SetCreateHook(nil)
	mustCreate(t, c, createMachine("b", "m-b", 1, active, machinev1alpha1.Power_POWER_ON))
}

// A terminated machine has no guest to migrate: Migrate is UNSUPPORTED, as a
// real host answers for a machine that does not run.
func TestMachineRuntimeTerminatedNeverMigrates(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := newMachineClient(t, f)
	req := createMachine("a", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, c, req)
	f.SetTerminated("a", true)
	_, err := c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: req.GetRef(), TargetEndpoint: "fake://b", AttemptId: "a1"})
	if eristatus.Reason(err) != eristatus.ReasonUnsupported {
		t.Fatalf("Migrate of a terminated machine: %v, want UNSUPPORTED", err)
	}
}

// A guest that ignores its shutdown runs on, and stops once it does not ignore it any more.
// Switched on again before that, it never stopped.
func TestMachineRuntimeIgnoresStops(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := newMachineClient(t, f)
	req := createMachine("a", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, c, req)
	ask := func(p machinev1alpha1.Power) {
		t.Helper()
		if _, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: req.GetRef(), Power: p}); err != nil {
			t.Fatal(err)
		}
	}
	is := func(want machinev1alpha1.MachineState) {
		t.Helper()
		if m := getMachine(t, c, "a"); m.GetState() != want {
			t.Fatalf("the machine is %v, want %v", m.GetState(), want)
		}
	}
	is(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING)
	f.IgnoreStops(true)
	ask(machinev1alpha1.Power_POWER_OFF)
	is(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING)
	ask(machinev1alpha1.Power_POWER_ON)
	is(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING)
	ask(machinev1alpha1.Power_POWER_OFF)
	f.IgnoreStops(false)
	is(machinev1alpha1.MachineState_MACHINE_STATE_STOPPED)
}
