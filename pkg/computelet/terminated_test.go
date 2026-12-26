// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// deadMachine is web's machine, held ACTIVE at epoch 1, TERMINATED.
func deadMachine(mutate ...func(*machinev1alpha1.Machine)) *machinev1alpha1.Machine {
	m := &machinev1alpha1.Machine{
		Ref:   &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m-web", Epoch: 1},
		Mode:  corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		State: machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED,
		Power: machinev1alpha1.Power_POWER_OFF,
	}
	for _, f := range mutate {
		f(m)
	}
	return m
}

// TestTerminated: a machine that terminated is reported only while it
// should run as the holder at its instance's epoch, and no migration
// is in progress on it (terminated-recovery spec §1).
func TestTerminated(t *testing.T) {
	succeeded := func(m *machinev1alpha1.Machine) {
		m.Migration = &machinev1alpha1.MigrationStatus{TargetEndpoint: "fake://t", Phase: machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED}
	}
	running := func(m *machinev1alpha1.Machine) {
		m.Migration = &machinev1alpha1.MigrationStatus{TargetEndpoint: "fake://t", Phase: machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING}
	}
	for _, tt := range []struct {
		name    string
		inst    *runtimev1alpha1.MachineInstance
		machine *machinev1alpha1.Machine
		want    bool
	}{
		{"a dead VM that should run", boundInstance(), deadMachine(), true},
		{"a running machine", boundInstance(), deadMachine(func(m *machinev1alpha1.Machine) { m.State = machinev1alpha1.MachineState_MACHINE_STATE_RUNNING }), false},
		{"a stopped machine", boundInstance(), deadMachine(func(m *machinev1alpha1.Machine) { m.State = machinev1alpha1.MachineState_MACHINE_STATE_STOPPED }), false},
		{"powered off", boundInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Power = runtimev1alpha1.PowerOff }), deadMachine(), false},
		{"a migration target", boundInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Role = runtimev1alpha1.RoleMigrationTarget }), deadMachine(), false},
		{"a target that became the execution, not yet promoted", boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://web"}
		}), deadMachine(), false},
		{"a promoted target", boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://web"}
			i.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionPromoted, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonPromoted}}
		}), deadMachine(), true},
		{"a promoted target, which keeps the attempt it received", boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://web"}
			i.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
			i.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionPromoted, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonPromoted}}
		}), deadMachine(), true},
		{"held as a migration target", boundInstance(), deadMachine(func(m *machinev1alpha1.Machine) { m.Mode = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET }), false},
		{"held at another epoch", boundInstance(), deadMachine(func(m *machinev1alpha1.Machine) { m.Ref.Epoch = 2 }), false},
		{"a source handed a target endpoint", boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1"}
		}), deadMachine(), false},
		{"a source whose endpoint was withdrawn", boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1", Withdrawn: true}
		}), deadMachine(), false},
		{"a source migrating", boundInstance(), deadMachine(running), false},
		{"a source that migrated away", boundInstance(), deadMachine(succeeded), false},
		{"a source whose report says it migrated away", boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: runtimev1alpha1.InstanceMigrationSucceeded}
		}), deadMachine(), false},
		{"a source whose migration failed before", boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: runtimev1alpha1.InstanceMigrationFailed}
		}), deadMachine(), true},
	} {
		if got := Terminated(tt.inst, tt.machine); got != tt.want {
			t.Errorf("%s: Terminated = %v, want %v", tt.name, got, tt.want)
		}
	}
}

// TestTerminations: an instance is timed from when its machine was first
// seen terminated; one that leaves the state starts over.
func TestTerminations(t *testing.T) {
	var ts terminations
	t0 := time.Unix(1000, 0)
	if got := ts.observe("a", true, t0); !got.Equal(t0) {
		t.Fatalf("first sighting: %v, want %v", got, t0)
	}
	if got := ts.observe("a", true, t0.Add(5*time.Second)); !got.Equal(t0) {
		t.Fatalf("still terminated: %v, want %v", got, t0)
	}
	if got := ts.observe("a", false, t0.Add(6*time.Second)); !got.IsZero() {
		t.Fatalf("running again: %v, want zero", got)
	}
	if got := ts.observe("a", true, t0.Add(7*time.Second)); !got.Equal(t0.Add(7 * time.Second)) {
		t.Fatalf("terminated again: %v, want the new sighting", got)
	}
	ts.forget("a")
	if got := ts.observe("a", false, t0.Add(8*time.Second)); !got.IsZero() {
		t.Fatalf("forgotten: %v", got)
	}
}

// TestRecoveryRequest: the computelet asks for recovery with reason Terminated
// at the copy's generation, unless the copy shows a request already.
func TestRecoveryRequest(t *testing.T) {
	inst := boundInstance(func(i *runtimev1alpha1.MachineInstance) { i.Generation = 3 })
	now := metav1.Unix(1040, 0)
	obj := RecoveryRequest(inst, testHost, 30*time.Second, now)
	if obj == nil || obj.Status == nil || len(obj.Status.Conditions) != 1 {
		t.Fatalf("RecoveryRequest = %+v, want one condition", obj)
	}
	if obj.UID == nil || *obj.UID != inst.UID {
		t.Fatalf("the apply is not guarded by the copy's UID: %v", obj.UID)
	}
	c := obj.Status.Conditions[0]
	if *c.Type != runtimev1alpha1.ConditionRecoveryRequested || *c.Status != metav1.ConditionTrue || *c.Reason != runtimev1alpha1.ReasonTerminated ||
		*c.ObservedGeneration != 3 || !c.LastTransitionTime.Equal(&now) || *c.Message == "" {
		t.Fatalf("condition %+v", c)
	}

	for _, reason := range []string{runtimev1alpha1.ReasonTerminated, runtimev1alpha1.ReasonHostLost} {
		shown := inst.DeepCopy()
		meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{
			Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: reason, ObservedGeneration: 3,
		})
		if got := RecoveryRequest(shown, testHost, 30*time.Second, now); got != nil {
			t.Errorf("a copy that shows RecoveryRequested=True/%s at its generation is asked again: %+v", reason, got)
		}
	}
	// The host was lost and is back: the hostwatch's word is no request, and replaced one.
	held := inst.DeepCopy()
	meta.SetStatusCondition(&held.Status.Conditions, metav1.Condition{
		Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonHostsLost, ObservedGeneration: 3,
	})
	if RecoveryRequest(held, testHost, 30*time.Second, now) == nil || BindingChangedRequest(held, "changed", now) == nil {
		t.Error("nothing is asked over RecoveryRequested=False/HostsLost")
	}
	stale := inst.DeepCopy()
	meta.SetStatusCondition(&stale.Status.Conditions, metav1.Condition{
		Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated, ObservedGeneration: 2,
	})
	if RecoveryRequest(stale, testHost, 30*time.Second, now) == nil {
		t.Error("a request stamped with an older generation is not asked again, so the broker never reflects it")
	}
}

// TestRecoveryRequestLeavesALostHostsRequest: a request for another reason
// than Terminated, the hostwatch's HostLost above all, is never replaced, at
// whatever generation: a HostLost Fence fences the host's addresses, a
// Terminated one does not.
func TestRecoveryRequestLeavesALostHostsRequest(t *testing.T) {
	inst := boundInstance(func(i *runtimev1alpha1.MachineInstance) { i.Generation = 3 })
	meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{
		Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost, ObservedGeneration: 2,
	})
	if got := RecoveryRequest(inst, testHost, 30*time.Second, metav1.Unix(1040, 0)); got != nil {
		t.Fatalf("an older generation's HostLost request is replaced by %+v", got)
	}
}
