// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// conditionApplied is the last condition of type t the reconciler applied
// to the instance, nil if none.
func (h *harness) conditionApplied(t string) *metav1ac.ConditionApplyConfiguration {
	h.mu.Lock()
	defer h.mu.Unlock()
	var found *metav1ac.ConditionApplyConfiguration
	for _, obj := range h.applied {
		inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration)
		if !ok || inst.Status == nil {
			continue
		}
		for i := range inst.Status.Conditions {
			if c := &inst.Status.Conditions[i]; c.Type != nil && *c.Type == t {
				found = c
			}
		}
	}
	return found
}

// A target whose VMM died after the transfer is never recorded promoted:
// the Promote's answer, or the machine it observes, says the execution
// state is lost, and the computelet asks central to recover the instance
// at once (RecoveryRequested=True/Terminated, ExecutionStateLost), as for a
// machine that terminated. The VMM dies before central's commit, after it
// but before the Promote, or after the Promote, whose answer is lost.
func TestPromoteOfALostExecutionState(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*harness)
		// retries is how many reconciles fail first (the lost answer).
		retries int
	}{
		{name: "the VMM died before central's commit", setup: func(h *harness) { h.machines.SetTerminated("ci-web", true) }},
		{name: "the VMM died after the commit, before the Promote", setup: func(h *harness) {
			h.machines.SetPromoteHook(func(*machinev1alpha1.MachineRef) fake.PromoteFault { return fake.PromoteLostBefore })
		}},
		{name: "the VMM died after the Promote, whose answer was lost", retries: 1, setup: func(h *harness) {
			h.machines.SetPromoteHook(func(*machinev1alpha1.MachineRef) fake.PromoteFault { return fake.PromoteLostAfter })
			h.machines.DropAnswers("Promote", 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, boundInstance(promotable, withVolumes("root")), boundGrant(atEpoch2, withFinalizer), volumeGrant("root", connected, ofPromotable))
			h.target(t, "root")
			tc.setup(h)
			for range tc.retries {
				if _, err := h.reconcile(t); err == nil {
					t.Fatal("a reconcile whose Promote answer was lost succeeded")
				}
				if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c != nil {
					t.Fatalf("a lost answer asked for recovery: %+v", c)
				}
			}
			h.reconcileOK(t)
			if c := h.conditionApplied(runtimev1alpha1.ConditionPromoted); c != nil {
				t.Errorf("the lost target was recorded promoted: %+v", c)
			}
			c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested)
			if c == nil || *c.Status != "True" || *c.Reason != runtimev1alpha1.ReasonTerminated || !strings.HasPrefix(*c.Message, ExecutionStateLostMessage) {
				t.Fatalf("RecoveryRequested %+v, want True/Terminated with %s", c, ExecutionStateLostMessage)
			}
		})
	}
}

// A Promote the provider cannot answer now proves nothing: it is retried,
// and neither records the promotion nor asks for recovery.
func TestPromoteUnavailableIsRetried(t *testing.T) {
	h := newHarness(t, boundInstance(promotable, withVolumes("root")), boundGrant(atEpoch2, withFinalizer), volumeGrant("root", connected, ofPromotable))
	h.target(t, "root")
	h.calls.failWith(promoteMachine, status.Error(codes.Unavailable, "the VMM does not answer"))
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("a reconcile whose Promote is UNAVAILABLE succeeded")
	}
	for _, c := range []string{runtimev1alpha1.ConditionPromoted, runtimev1alpha1.ConditionRecoveryRequested} {
		if got := h.conditionApplied(c); got != nil {
			t.Errorf("%s applied after an UNAVAILABLE Promote: %+v", c, got)
		}
	}
}

// PromoteEvidence reads the machine a Promote returned: running or stopped
// as the instance's own machine is promoted; TERMINATED or lost is a lost
// execution state; anything else, or another machine, proves nothing.
func TestPromoteEvidence(t *testing.T) {
	ref := &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 2}
	m := func(state machinev1alpha1.MachineState, mutate ...func(*machinev1alpha1.Machine)) *machinev1alpha1.Machine {
		got := &machinev1alpha1.Machine{Ref: &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 2}, State: state}
		for _, f := range mutate {
			f(got)
		}
		return got
	}
	for _, tc := range []struct {
		name    string
		machine *machinev1alpha1.Machine
		want    PromoteOutcome
	}{
		{"running", m(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING), PromoteConfirmed},
		{"stopped", m(machinev1alpha1.MachineState_MACHINE_STATE_STOPPED), PromoteConfirmed},
		{"terminated", m(machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED), PromoteLost},
		{"lost", m(machinev1alpha1.MachineState_MACHINE_STATE_PENDING, func(x *machinev1alpha1.Machine) {
			x.ExecutionState = machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST
		}), PromoteLost},
		{"pending: the VMM does not answer", m(machinev1alpha1.MachineState_MACHINE_STATE_PENDING), PromoteUncertain},
		{"no machine", nil, PromoteUncertain},
		{"another epoch's machine", m(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING, func(x *machinev1alpha1.Machine) { x.Ref.Epoch = 3 }), PromoteUncertain},
		{"another Machine's", m(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING, func(x *machinev1alpha1.Machine) { x.Ref.MachineId = "other" }), PromoteUncertain},
	} {
		if got := PromoteEvidence(ref, tc.machine); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
