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

// Central ends an epoch, which is a range of its cell's, for the first two of these, by a
// Fence: nobody can be asked to let go, or the operator does not want to wait for it. A cell
// ends one of its own for any of the others.
const (
	EndingManual         = Ending(runtimev1alpha1.FenceReasonManual)
	EndingCellLost       = Ending(runtimev1alpha1.FenceReasonCellLost)
	EndingHostLost       = Ending(runtimev1alpha1.FenceReasonHostLost)
	EndingTerminated     = Ending(runtimev1alpha1.ReasonTerminated)
	EndingBindingChanged = Ending(runtimev1alpha1.ReasonBindingChanged)
	EndingMemoryDropped  = Ending(runtimev1alpha1.ReasonMemoryDropped)
)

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
// if it does not say so: too many of its hosts are lost (HostsLost). It says it of an
// assignment, which it recovers itself, and of an instance that holds a place.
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
