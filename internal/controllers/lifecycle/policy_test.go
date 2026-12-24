// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestDecide(t *testing.T) {
	const (
		host   = EndingHostLost
		cell   = EndingCellLost
		manual = EndingManual
		dead   = EndingTerminated
		rebind = EndingBindingChanged
		memory = EndingMemoryDropped
	)
	tests := []struct {
		policy  runtimev1alpha1.RecoveryPolicy
		trigger Ending
		want    Action
	}{
		{runtimev1alpha1.RecoveryPolicyFenceAndRecover, host, FenceThenAdvance},
		{runtimev1alpha1.RecoveryPolicyFenceAndRecover, cell, FenceThenAdvance},
		{runtimev1alpha1.RecoveryPolicyFenceAndRecover, manual, FenceThenAdvance},
		{"", host, FenceThenAdvance},
		{"", cell, FenceThenAdvance},
		{runtimev1alpha1.RecoveryPolicyWait, host, FenceThenHold},
		{runtimev1alpha1.RecoveryPolicyWait, cell, FenceThenHold},
		{runtimev1alpha1.RecoveryPolicyWait, manual, FenceThenAdvance},
		{runtimev1alpha1.RecoveryPolicyManual, host, AwaitOperator},
		{runtimev1alpha1.RecoveryPolicyManual, cell, AwaitOperator},
		{runtimev1alpha1.RecoveryPolicyManual, manual, FenceThenAdvance},
		{runtimev1alpha1.RecoveryPolicyFenceAndRecover, dead, ReleaseThenAdvance},
		{"", dead, ReleaseThenAdvance},
		{runtimev1alpha1.RecoveryPolicyWait, dead, AwaitOperator},
		{runtimev1alpha1.RecoveryPolicyManual, dead, AwaitOperator},
		{runtimev1alpha1.RecoveryPolicyFenceAndRecover, rebind, ReleaseThenAdvance},
		{runtimev1alpha1.RecoveryPolicyWait, rebind, AwaitOperator},
		{runtimev1alpha1.RecoveryPolicyManual, rebind, AwaitOperator},
		{runtimev1alpha1.RecoveryPolicyFenceAndRecover, memory, ReleaseThenAdvance},
		{runtimev1alpha1.RecoveryPolicyWait, memory, ReleaseThenAdvance},
		{runtimev1alpha1.RecoveryPolicyManual, memory, ReleaseThenAdvance},
	}
	for _, tt := range tests {
		if got := Decide(tt.policy, tt.trigger); got != tt.want {
			t.Errorf("Decide(%q, %q) = %v, want %v", tt.policy, tt.trigger, got, tt.want)
		}
	}
}

func TestPolicyOf(t *testing.T) {
	if got := PolicyOf(nil); got != runtimev1alpha1.RecoveryPolicyFenceAndRecover {
		t.Errorf("no instance: %q", got)
	}
	inst := &runtimev1alpha1.MachineInstance{}
	if got := PolicyOf(inst); got != runtimev1alpha1.RecoveryPolicyFenceAndRecover {
		t.Errorf("no recovery: %q", got)
	}
	inst.Spec.Class.Recovery = &runtimev1alpha1.InstanceRecovery{}
	if got := PolicyOf(inst); got != runtimev1alpha1.RecoveryPolicyFenceAndRecover {
		t.Errorf("empty policy: %q", got)
	}
	inst.Spec.Class.Recovery.Policy = runtimev1alpha1.RecoveryPolicyManual
	if got := PolicyOf(inst); got != runtimev1alpha1.RecoveryPolicyManual {
		t.Errorf("Manual: %q", got)
	}
}

func TestTrigger(t *testing.T) {
	machine := func(epoch int64, annotation string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{Status: computev1alpha1.MachineStatus{Epoch: epoch}}
		if annotation != "" {
			m.Annotations = map[string]string{computev1alpha1.AnnotationRecover: annotation}
		}
		return m
	}
	requested := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
		Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost,
	}}}}
	notRequested := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
		Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionFalse, Reason: "Returned",
	}}}}
	requestedFor := func(reason string) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
			Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: reason,
		}}}}
	}
	fenced := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Reason: runtimev1alpha1.FenceReasonCellLost}}
	// lostTarget is a migration target turned Active at epoch 2 (central
	// committed), never promoted, whose computelet found its received
	// execution state lost ([af] §4.22.2, "The recovery path").
	lostTarget := &runtimev1alpha1.MachineInstance{
		Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 2, Role: runtimev1alpha1.RoleActive},
		Status: runtimev1alpha1.MachineInstanceStatus{
			Migration: &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://t"},
			Conditions: []metav1.Condition{{
				Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated, Message: "ExecutionStateLost: the host reports it lost",
			}},
		},
	}

	tests := []struct {
		name     string
		m        *computev1alpha1.Machine
		inst     *runtimev1alpha1.MachineInstance
		fence    *runtimev1alpha1.Fence
		cellLost bool
		want     Ending
	}{
		{name: "nothing", m: machine(1, ""), inst: notRequested},
		{name: "no instance", m: machine(1, "")},
		{name: "the annotation names the epoch", m: machine(2, "2"), want: EndingManual},
		{name: "the annotation names an earlier epoch", m: machine(2, "1")},
		{name: "the annotation is no number", m: machine(2, "now")},
		{name: "the annotation names epoch 0 of a Machine not yet initialised", m: machine(0, "0")},
		{name: "the annotation outranks a host loss", m: machine(1, "1"), inst: requested, want: EndingManual},
		{name: "a Fence of the epoch", m: machine(1, ""), fence: fenced, want: EndingCellLost},
		{name: "a Fence outranks a host loss", m: machine(1, ""), inst: requested, fence: fenced, want: EndingCellLost},
		{name: "the cell asks for recovery", m: machine(1, ""), inst: requested, want: EndingHostLost},
		{name: "the host loss outranks the cell loss", m: machine(1, ""), inst: requested, cellLost: true, want: EndingHostLost},
		{name: "the cell is lost", m: machine(1, ""), inst: notRequested, cellLost: true, want: EndingCellLost},
		{name: "the machine terminated", m: machine(1, ""), inst: requestedFor(runtimev1alpha1.ReasonTerminated), want: EndingTerminated},
		{name: "an interface was rebound", m: machine(1, ""), inst: requestedFor(runtimev1alpha1.ReasonBindingChanged), want: EndingBindingChanged},
		{name: "a target lacks its guest's memory", m: machine(1, ""), inst: requestedFor(runtimev1alpha1.ReasonMemoryDropped), want: EndingMemoryDropped},
		{name: "the machine terminated, and the cell is lost", m: machine(1, ""), inst: requestedFor(runtimev1alpha1.ReasonTerminated), cellLost: true, want: EndingTerminated},
		{name: "a committed, unpromoted target whose received execution state is lost asks for Terminated recovery, not HostLost", m: machine(2, ""),
			inst: lostTarget, want: EndingTerminated},
		{name: "a reason this controller does not know reads as a lost host", m: machine(1, ""), inst: requestedFor("Unheard"), want: EndingHostLost},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Trigger(tt.m, tt.inst, tt.fence, tt.cellLost); got != tt.want {
				t.Fatalf("Trigger = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestReached(t *testing.T) {
	inst := func(power runtimev1alpha1.Power, state runtimev1alpha1.InstanceState) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{
			Spec:   runtimev1alpha1.MachineInstanceSpec{Power: power},
			Status: runtimev1alpha1.MachineInstanceStatus{State: state},
		}
	}
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		want bool
	}{
		{"no instance", nil, false},
		{"running", inst(runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateRunning), true},
		{"running, power unset", inst("", runtimev1alpha1.InstanceStateRunning), true},
		{"pending", inst(runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStatePending), false},
		{"stopped and off", inst(runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped), true},
		{"running but off", inst(runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateRunning), false},
	} {
		if got := Reached(tt.inst); got != tt.want {
			t.Errorf("%s: Reached = %v, want %v", tt.name, got, tt.want)
		}
	}
}
