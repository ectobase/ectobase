// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// lastState is the last state the reconciler applied to the instance.
func (h *harness) lastState() (state runtimev1alpha1.InstanceState) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, obj := range h.applied {
		if inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && inst.Status != nil && inst.Status.State != nil {
			state = *inst.Status.State
		}
	}
	return state
}

// A guest that a failed migration left standing still is shown as that, with
// the runtime's word, before the failure is reported. It is neither promoted,
// made anew nor recovered, and it runs again when its host gets it to.
func TestAGuestThatStandsStillIsReportedAndLeftAlone(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant(withFinalizer))
	h.running(t)
	h.machines.HoldRequest("ci-web", true)
	for range 3 {
		h.reconcileOK(t)
	}
	if got := h.lastState(); got != runtimev1alpha1.InstanceStatePaused {
		t.Fatalf("state %q, want %s (calls %v)", got, runtimev1alpha1.InstanceStatePaused, h.calls.methods())
	}
	if c := h.lastReady(); *c.Status != "False" || *c.Reason != runtimev1alpha1.ReasonPaused {
		t.Fatalf("Ready %+v, want False/%s", c, runtimev1alpha1.ReasonPaused)
	}
	if r, ok := h.migrationReport(); !ok || r.Phase == nil || *r.Phase != runtimev1alpha1.InstanceMigrationFailed || r.TransferStarted != nil || r.Durable == nil {
		t.Fatalf("migration report %+v, want a durable Failed before the transfer", r)
	}
	paused, failed := -1, -1
	for i, obj := range h.applied {
		inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration)
		if !ok || inst.Status == nil {
			continue
		}
		if inst.Status.State != nil && *inst.Status.State == runtimev1alpha1.InstanceStatePaused && paused < 0 {
			paused = i
		}
		if mig := inst.Status.Migration; mig != nil && mig.Phase != nil && *mig.Phase == runtimev1alpha1.InstanceMigrationFailed && failed < 0 {
			failed = i
		}
	}
	if paused > failed {
		t.Fatalf("the failure is reported in write %d, the paused guest in %d; want the guest first", failed, paused)
	}
	h.expectNoPromote(t)
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c != nil {
		t.Fatalf("RecoveryRequested %+v for a guest that stands still", c)
	}
	if n := h.calls.count(updatePower); n != 0 {
		t.Fatalf("UpdatePower called %d times", n)
	}

	h.machines.HoldRequest("ci-web", false)
	h.reconcileOK(t)
	if got := h.lastState(); got != runtimev1alpha1.InstanceStateRunning {
		t.Fatalf("state %q once its host got the guest to run, want Running", got)
	}
}

// The user powers off a guest that stands still like any other.
func TestAGuestThatStandsStillIsPoweredOff(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant(withFinalizer))
	h.running(t)
	h.machines.HoldRequest("ci-web", true)
	h.reconcileOK(t)
	h.reconcileOK(t)
	h.setInstance(t, boundInstance(powered(runtimev1alpha1.PowerOff)))
	h.reconcileOK(t)
	h.reconcileOK(t)
	if n := h.calls.count(updatePower); n == 0 {
		t.Fatal("the power change is not passed on")
	}
	if got := h.lastState(); got != runtimev1alpha1.InstanceStateStopped {
		t.Fatalf("state %q, want Stopped", got)
	}
}

// Only a machine its host holds as its own stands still; a received target is
// PAUSED too, and waits for its Promote.
func TestStandsStill(t *testing.T) {
	const paused, runs = machinev1alpha1.MachineState_MACHINE_STATE_PAUSED, machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
	const own, target = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	for _, tt := range []struct {
		name    string
		state   machinev1alpha1.MachineState
		mode    corev1alpha1.GrantMode
		receive machinev1alpha1.MigrationReceiveState
		want    bool
	}{
		{"a source", paused, own, machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_UNSPECIFIED, true},
		{"a source received here earlier", paused, own, machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTED, true},
		{"a received target", paused, target, machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED, false},
		{"a target whose Promote was cut short", paused, own, machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTING, false},
		{"a running one", runs, own, machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_UNSPECIFIED, false},
	} {
		if got := StandsStill(&machinev1alpha1.Machine{State: tt.state, Mode: tt.mode, Receive: &machinev1alpha1.MigrationReceive{State: tt.receive}}); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}
