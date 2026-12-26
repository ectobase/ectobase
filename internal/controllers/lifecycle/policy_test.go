// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestRecoveryAsked(t *testing.T) {
	for _, tt := range []struct {
		name, annotation string
		epoch            int64
		want             bool
	}{
		{"nothing", "", 1, false},
		{"it names the epoch", "2", 2, true},
		{"it names an earlier epoch", "1", 2, false},
		{"it is no number", "now", 2, false},
		{"it names epoch 0 of a Machine not yet initialised", "0", 0, false},
	} {
		m := &computev1alpha1.Machine{Status: computev1alpha1.MachineStatus{Epoch: tt.epoch}}
		if tt.annotation != "" {
			m.Annotations = map[string]string{computev1alpha1.AnnotationRecover: tt.annotation}
		}
		if got := RecoveryAsked(m); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}

// TestRequestedReason: only a reason that this controller knows says that the host is alive.
func TestRequestedReason(t *testing.T) {
	for reason, want := range map[string]Ending{
		runtimev1alpha1.ReasonHostLost:       EndingHostLost,
		runtimev1alpha1.ReasonTerminated:     EndingTerminated,
		runtimev1alpha1.ReasonBindingChanged: EndingBindingChanged,
		runtimev1alpha1.ReasonMemoryDropped:  EndingMemoryDropped,
		"Unheard":                            EndingHostLost,
	} {
		inst := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
			Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: reason,
		}}}}
		if got := RequestedReason(inst); got != want {
			t.Errorf("%s: %q, want %q", reason, got, want)
		}
		if got := HostLossRequested(inst); got != (want == EndingHostLost) {
			t.Errorf("%s: the host is lost: %v", reason, got)
		}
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
