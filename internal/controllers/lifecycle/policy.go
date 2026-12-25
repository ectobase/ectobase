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

// Ending is why an epoch has to end before its Machine does, "" for nothing.
type Ending string

// Three end it by a Fence: nobody can be asked to let go, or the operator does
// not want to wait for it. The others end it by a release (status.release): its
// machine is no more, on a host that is alive and lets go of what it had.
const (
	EndingManual         = Ending(runtimev1alpha1.FenceReasonManual)
	EndingHostLost       = Ending(runtimev1alpha1.FenceReasonHostLost)
	EndingCellLost       = Ending(runtimev1alpha1.FenceReasonCellLost)
	EndingTerminated     = Ending(computev1alpha1.ReleaseReasonTerminated)
	EndingBindingChanged = Ending(computev1alpha1.ReleaseReasonBindingChanged)
	EndingMemoryDropped  = Ending(computev1alpha1.ReleaseReasonMemoryDropped)
)

// Releases reports whether e ends an epoch by a release.
func (e Ending) Releases() bool {
	return e == EndingTerminated || e == EndingBindingChanged || e == EndingMemoryDropped
}

// Action is what the lifecycle controller does about an epoch's Ending.
type Action int

const (
	// AwaitOperator reports Recovery=False/AwaitingOperator and does nothing else.
	AwaitOperator Action = iota + 1
	// FenceThenHold fences the epoch, then reports AwaitingOperator.
	FenceThenHold
	// FenceThenAdvance fences the epoch, then advances the Machine to the next.
	FenceThenAdvance
	// ReleaseThenAdvance has the epoch's hosts let go of everything, then
	// advances the Machine to the next.
	ReleaseThenAdvance
)

func (a Action) String() string {
	switch a {
	case AwaitOperator:
		return "AwaitOperator"
	case FenceThenHold:
		return "FenceThenHold"
	case FenceThenAdvance:
		return "FenceThenAdvance"
	case ReleaseThenAdvance:
		return "ReleaseThenAdvance"
	default:
		return "Action(" + strconv.Itoa(int(a)) + ")"
	}
}

// Decide is the policy table (recovery spec §4). The operator's annotation
// always fences and advances. A lost host or cell does what the policy says:
// FenceAndRecover (also the empty policy) fences and advances, Wait fences
// and holds, Manual only reports that it waits.
//
// A machine that ended on a host that is alive is released and started again
// under FenceAndRecover. Under the two other policies nothing is done to it: its
// disks stay where they are for the operator to look at. One that a migration
// left without some of its memory starts from its volumes whatever the policy
// says: it was to go on running, and nothing of it is left to look at.
func Decide(policy runtimev1alpha1.RecoveryPolicy, why Ending) Action {
	switch {
	case why == EndingManual:
		return FenceThenAdvance
	case why == EndingMemoryDropped:
		return ReleaseThenAdvance
	case why.Releases():
		if policy == runtimev1alpha1.RecoveryPolicyWait || policy == runtimev1alpha1.RecoveryPolicyManual {
			return AwaitOperator
		}
		return ReleaseThenAdvance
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
//  3. inst's RecoveryRequested, by which its cell asks for the end of its
//     epoch: see RequestedReason
//  4. inst's cell being Lost: CellLost
func Trigger(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, fence *runtimev1alpha1.Fence, cellLost bool) Ending {
	switch {
	case RecoveryAsked(m):
		return EndingManual
	case fence != nil:
		return Ending(fence.Spec.Reason)
	case inst != nil && meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested):
		return RequestedReason(inst)
	case cellLost:
		return EndingCellLost
	default:
		return ""
	}
}

// RequestedReason is why inst's RecoveryRequested asks for the end of its epoch:
// its computelet saw its machine terminate on a host that is alive
// (Terminated), gave up a received one before it ran (MemoryDropped), or saw the
// host answer another binding for an interface than the one bound at the epoch
// (BindingChanged); HostLost for the hostwatch's lost host and for any other
// reason, which says nothing of the host being alive.
func RequestedReason(inst *runtimev1alpha1.MachineInstance) Ending {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil {
		switch c.Reason {
		case runtimev1alpha1.ReasonTerminated:
			return EndingTerminated
		case runtimev1alpha1.ReasonMemoryDropped:
			return EndingMemoryDropped
		case runtimev1alpha1.ReasonBindingChanged:
			return EndingBindingChanged
		}
	}
	return EndingHostLost
}

// HostLossRequested reports whether inst's cell asks for its recovery
// because its host is lost: RecoveryRequested=True for any reason that
// does not say the host is alive (see RequestedReason).
func HostLossRequested(inst *runtimev1alpha1.MachineInstance) bool {
	return meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested) &&
		RequestedReason(inst) == EndingHostLost
}

// RecoveryHeld is why inst's cell starts no recovery although inst's host is lost, nil
// if it does not say so: too many of its hosts are lost (HostsLost). The cell says it of
// an assignment too, which it recovers itself.
func RecoveryHeld(inst *runtimev1alpha1.MachineInstance) *metav1.Condition {
	if inst == nil {
		return nil
	}
	by := runtimev1alpha1.ConditionRecoveryRequested
	if inst.Spec.Role == runtimev1alpha1.RoleAssignment {
		by = runtimev1alpha1.ConditionLocalRecovery
	}
	if c := meta.FindStatusCondition(inst.Status.Conditions, by); c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonHostsLost {
		return c
	}
	return nil
}

// HostLost reports whether inst's cell says that its host is lost, whether or not it
// asks for the recovery already.
func HostLost(inst *runtimev1alpha1.MachineInstance) bool {
	return HostLossRequested(inst) || RecoveryHeld(inst) != nil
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
