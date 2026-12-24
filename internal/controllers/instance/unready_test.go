// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// The Machine says why its instance is not Ready, and of which epoch that is; it
// says nothing once the instance is Ready, and never keeps an earlier epoch's word.
func TestAMachineSaysWhyItsInstanceIsNotReady(t *testing.T) {
	m := testMachine()
	m.Generation = 4
	now := metav1.NewTime(time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC))
	inst := func(status metav1.ConditionStatus, reason, message string) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 3},
			Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
				Type: runtimev1alpha1.ConditionReady, Status: status, Reason: reason, Message: message, ObservedGeneration: 9}}}}
	}
	// after is m once got was applied to it, and says its InstanceReady.
	after := func(m *computev1alpha1.Machine, i *runtimev1alpha1.MachineInstance) (*computev1alpha1.Machine, *metav1.Condition) {
		t.Helper()
		got := ProjectStatusWith(m, i, VolumesReady(nil), nil, nil, now)
		if got == nil {
			t.Fatal("nothing is written")
		}
		shown := m.DeepCopy()
		shown.Status = computev1alpha1.MachineStatus{State: *got.Status.State, Host: *got.Status.Host, Epoch: m.Status.Epoch}
		for _, c := range got.Status.Conditions {
			meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{Type: *c.Type, Status: *c.Status, Reason: *c.Reason,
				Message: *c.Message, ObservedGeneration: *c.ObservedGeneration, LastTransitionTime: now})
		}
		if again := ProjectStatusWith(shown, i, VolumesReady(nil), nil, nil, now); again != nil {
			t.Fatalf("written again: %+v", again)
		}
		return shown, meta.FindStatusCondition(shown.Status.Conditions, computev1alpha1.ConditionInstanceReady)
	}

	waits := inst(metav1.ConditionFalse, runtimev1alpha1.ReasonWaitingForGrants, "waiting for the grant of volume data")
	shown, c := after(m, waits)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonWaitingForGrants ||
		c.Message != "epoch 3: waiting for the grant of volume data" || c.ObservedGeneration != 4 {
		t.Fatalf("InstanceReady = %+v", c)
	}
	delegated := waits.DeepCopy()
	delegated.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 6}
	if _, c := after(shown, delegated); c == nil || c.Message != "epoch 6: waiting for the grant of volume data" {
		t.Fatalf("of a delegated Machine's execution: %+v", c)
	}
	for name, i := range map[string]*runtimev1alpha1.MachineInstance{
		"ready":            inst(metav1.ConditionTrue, runtimev1alpha1.ReasonReady, "machine is Running"),
		"says nothing yet": {}, "no instance": nil,
	} {
		if _, c := after(shown, i); c != nil {
			t.Errorf("%s: InstanceReady = %+v, want none", name, c)
		}
	}

	shown.Status.State, shown.Status.Host = computev1alpha1.MachineStateRunning, "host-1"
	got := ProjectFenced(shown, nil)
	if got == nil {
		t.Fatal("the earlier epoch's state stays at a fenced epoch")
	}
	for _, c := range got.Status.Conditions {
		if *c.Type == computev1alpha1.ConditionInstanceReady {
			t.Errorf("a fenced epoch shows an earlier one's reason: %+v", c)
		}
	}
}
