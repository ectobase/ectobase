// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"strconv"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Action is what the lifecycle controller does about a trigger.
type Action int

const (
	// AwaitOperator reports Recovery=False/AwaitingOperator and does nothing else.
	AwaitOperator Action = iota + 1
	// FenceThenHold fences the epoch, then reports AwaitingOperator.
	FenceThenHold
	// FenceThenAdvance fences the epoch, then advances the Machine to the next.
	FenceThenAdvance
)

func (a Action) String() string {
	switch a {
	case AwaitOperator:
		return "AwaitOperator"
	case FenceThenHold:
		return "FenceThenHold"
	case FenceThenAdvance:
		return "FenceThenAdvance"
	default:
		return "Action(" + strconv.Itoa(int(a)) + ")"
	}
}

// Decide is the policy table (recovery spec §4). The operator's annotation
// always fences and advances. A lost host or cell does what the policy says:
// FenceAndRecover (also the empty policy) fences and advances, Wait fences
// and holds, Manual only reports that it waits.
func Decide(policy runtimev1alpha1.RecoveryPolicy, trigger runtimev1alpha1.FenceReason) Action {
	if trigger == runtimev1alpha1.FenceReasonManual {
		return FenceThenAdvance
	}
	switch policy {
	case runtimev1alpha1.RecoveryPolicyWait:
		return FenceThenHold
	case runtimev1alpha1.RecoveryPolicyManual:
		return AwaitOperator
	default:
		return FenceThenAdvance
	}
}

// PolicyOf is the recovery policy inst was expanded with, from its class.
// An instance without one, or no instance, is FenceAndRecover.
func PolicyOf(inst *runtimev1alpha1.MachineInstance) runtimev1alpha1.RecoveryPolicy {
	if inst == nil || inst.Spec.Class.Recovery == nil || inst.Spec.Class.Recovery.Policy == "" {
		return runtimev1alpha1.RecoveryPolicyFenceAndRecover
	}
	return inst.Spec.Class.Recovery.Policy
}

// Trigger is why m must leave its current epoch N, or "" if nothing asks it
// to. inst is m's instance at N (nil if there is none), fence the Fence of N
// (nil if there is none), and cellLost whether inst's cell is Lost. In order:
//  1. the annotation compute.ectobase.dev/recover naming N: Manual
//  2. a Fence of N: its reason. A fenced epoch is cut off at the backends and
//     must be left even if what triggered the Fence went away.
//  3. inst's RecoveryRequested, which its cell sets when its host is lost
//     (HostLost) or its machine terminated on a live host (Terminated):
//     see RequestedReason
//  4. inst's cell being Lost: CellLost
func Trigger(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, fence *runtimev1alpha1.Fence, cellLost bool) runtimev1alpha1.FenceReason {
	switch {
	case RecoveryAsked(m):
		return runtimev1alpha1.FenceReasonManual
	case fence != nil:
		return fence.Spec.Reason
	case inst != nil && meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested):
		return RequestedReason(inst)
	case cellLost:
		return runtimev1alpha1.FenceReasonCellLost
	default:
		return ""
	}
}

// RequestedReason is the Fence reason inst's RecoveryRequested asks for:
// Terminated when its computelet saw its machine terminate on a host that is
// alive (ReasonTerminated), or gave up a received one before it ran
// (ReasonMemoryDropped); BindingChanged when its computelet saw a host answer
// another binding for an interface than the one bound at the epoch
// (ReasonBindingChanged), handled as Terminated: a live host, fenced per
// policy without its addresses; HostLost for the hostwatch's lost host and for
// any other reason, as it was read before there were two.
func RequestedReason(inst *runtimev1alpha1.MachineInstance) runtimev1alpha1.FenceReason {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil {
		switch c.Reason {
		case runtimev1alpha1.ReasonTerminated, runtimev1alpha1.ReasonMemoryDropped:
			return runtimev1alpha1.FenceReasonTerminated
		case runtimev1alpha1.ReasonBindingChanged:
			return runtimev1alpha1.FenceReasonBindingChanged
		}
	}
	return runtimev1alpha1.FenceReasonHostLost
}

// HostLossRequested reports whether inst's cell asks for its recovery
// because its host is lost: RecoveryRequested=True for any reason but
// Terminated, which says the host is alive.
func HostLossRequested(inst *runtimev1alpha1.MachineInstance) bool {
	return meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested) &&
		RequestedReason(inst) == runtimev1alpha1.FenceReasonHostLost
}

// RecoveryAsked reports whether m's compute.ectobase.dev/recover annotation
// names its current epoch. Once the epoch moved past it, it means nothing.
func RecoveryAsked(m *computev1alpha1.Machine) bool {
	v, ok := m.Annotations[computev1alpha1.AnnotationRecover]
	return ok && m.Status.Epoch > 0 && v == strconv.FormatInt(m.Status.Epoch, 10)
}

// Reached reports whether inst runs as its power asks: Running, or Stopped
// when it is powered off. A recovered Machine is one whose new epoch did.
func Reached(inst *runtimev1alpha1.MachineInstance) bool {
	if inst == nil {
		return false
	}
	want := runtimev1alpha1.InstanceStateRunning
	if inst.Spec.Power == runtimev1alpha1.PowerOff {
		want = runtimev1alpha1.InstanceStateStopped
	}
	return inst.Status.State == want
}

// RejectedEverywhere reports whether inst's cell reports that no host takes
// it, and hosts of it rejected it for want of room: HostScheduled=False with
// reason Rejected, as the broker reflects it. Its Machine then waits for the
// operator (NoHostFits).
func RejectedEverywhere(inst *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonRejected
}
