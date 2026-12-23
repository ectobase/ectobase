// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// Fencing is the Recovery condition while f waits for its enforcers: Fencing,
// or FenceFailed once one reported Failed. Its message names the failures and
// what is still missing.
func Fencing(f *runtimev1alpha1.Fence) metav1.Condition {
	missing, failed := Unenforced(f)
	msg := fmt.Sprintf("fencing epoch %d (%s)", f.Spec.Epoch, f.Spec.Reason)
	reason := computev1alpha1.ReasonFencing
	if len(failed) > 0 {
		reason = computev1alpha1.ReasonFenceFailed
		parts := make([]string, 0, len(failed))
		for _, e := range failed {
			parts = append(parts, fmt.Sprintf("%s: %s", e.Name, e.Message))
		}
		msg += "; failed: " + strings.Join(parts, "; ")
	}
	if len(missing) > 0 {
		msg += "; waiting for: " + strings.Join(missing, ", ")
	}
	msg += WaitsForExclusion(f)
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: msg}
}

// WaitsForExclusion says, to be appended to a message, that f waits until an
// operator confirms the exclusion of its lost host, what is missing, and how to
// confirm it; "" if it does not. An enforcer that waits for it is Failed and
// names the annotation (M5 contracts, 12.3 and 12.4); one that failed for
// another reason needs no word of an operator's.
func WaitsForExclusion(f *runtimev1alpha1.Fence) string {
	const confirmed = runtimev1alpha1.AnnotationHostExclusionConfirmed
	_, failed := Unenforced(f)
	if !f.Spec.HostExclusionRequired || strings.TrimSpace(f.Annotations[confirmed]) != "" ||
		!slices.ContainsFunc(failed, func(e runtimev1alpha1.FenceEnforcerStatus) bool { return strings.Contains(e.Message, confirmed) }) {
		return ""
	}
	named := "no address of that host"
	if len(f.Spec.HostAddresses) > 0 {
		named = "only its addresses " + strings.Join(f.Spec.HostAddresses, ", ")
	}
	return fmt.Sprintf("; the Fence %s/%s waits for the exclusion of the lost host and names %s: once the host is off, rebooted or disconnected, annotate that Fence %s=<evidence>",
		f.Namespace, f.Name, named, confirmed)
}

// AwaitingOperator is the Recovery condition while the policy waits for the
// operator's annotation: after fencing the epoch (Wait), or before anything
// (Manual).
func AwaitingOperator(epoch int64, trigger runtimev1alpha1.FenceReason, fenced bool) metav1.Condition {
	policy, state := computev1alpha1.RecoveryPolicyManual, "is not recovered"
	if fenced {
		policy, state = computev1alpha1.RecoveryPolicyWait, "is fenced"
	}
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d %s (%s); the recovery policy is %s: annotate %s=%d to recover",
			epoch, state, trigger, policy, computev1alpha1.AnnotationRecover, epoch),
	}
}

// PlacedOnLostCell is the Recovery condition of an epoch placed on cell after
// it was Lost: no victim of the loss, so nothing recovers it automatically,
// and placement is sticky, so it stays there until the cell returns or the
// operator's annotation moves the Machine on.
func PlacedOnLostCell(epoch int64, cell string) metav1.Condition {
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d was placed on cell %s after it was Lost, and stays there: annotate %s=%d to recover",
			epoch, cell, computev1alpha1.AnnotationRecover, epoch),
	}
}

// InstanceGone is the Recovery condition once the Fence f of an epoch whose
// instance is gone is Complete: the recovery policy was the instance's, so
// nothing but the operator's annotation moves the Machine on.
func InstanceGone(f *runtimev1alpha1.Fence) metav1.Condition {
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonInstanceGone,
		Message: fmt.Sprintf("epoch %d is fenced (%s), but its instance is gone, and its recovery policy with it: annotate %s=%d to recover",
			f.Spec.Epoch, f.Spec.Reason, computev1alpha1.AnnotationRecover, f.Spec.Epoch),
	}
}

// Advancing is the Recovery condition once epoch is fenced and the Machine
// moved to the next.
func Advancing(epoch int64) metav1.Condition {
	return AdvancingTo(epoch, epoch+1)
}

// AdvancingTo is the Recovery condition once epoch is fenced and the Machine
// moved to epoch to: the next one an attempt has not burned (see NextEpoch).
func AdvancingTo(epoch, to int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonAdvancing,
		Message: fmt.Sprintf("epoch %d is fenced; the Machine moved to epoch %d", epoch, to)}
}

// BackingOff is the Recovery condition while the Machine, fenced by its
// Complete Fence f, waits until next before it advances again (see
// NextAdvance), to epoch to: the epoch the advance sets (see NextEpoch),
// past any an attempt burned.
func BackingOff(f *runtimev1alpha1.Fence, next time.Time, to int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonBackingOff,
		Message: fmt.Sprintf("epoch %d is fenced (%s); the Machine advanced moments ago and backs off: it moves to epoch %d at %s",
			f.Spec.Epoch, f.Spec.Reason, to, next.UTC().Format(time.RFC3339))}
}

// Recovered is the Recovery condition once the Machine runs at epoch.
func Recovered(epoch int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonRecovered,
		Message: fmt.Sprintf("the Machine runs at epoch %d", epoch)}
}

// RecoveryStatus returns the Machine status the lifecycle controller owns,
// whole: epoch with the end of its range (see epochRange), and the Recovery
// condition c, stamped with m's generation, its
// lastTransitionTime kept while its status holds. The apply carries m's UID
// and resourceVersion, so an epoch computed from a stale read never lands.
// It returns nil when m already shows exactly that.
func RecoveryStatus(m *computev1alpha1.Machine, epoch int64, c metav1.Condition, now metav1.Time) *computeac.MachineApplyConfiguration {
	c.Type = computev1alpha1.ConditionRecovery
	c.ObservedGeneration = m.Generation
	c.LastTransitionTime = now
	if prev := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery); prev != nil && prev.Status == c.Status {
		c.LastTransitionTime = prev.LastTransitionTime
		if prev.Reason == c.Reason && prev.Message == c.Message && prev.ObservedGeneration == c.ObservedGeneration && m.Status.Epoch == epoch {
			return nil
		}
	}
	status := computeac.MachineStatus().
		WithEpoch(epoch).
		WithConditions(metav1ac.Condition().
			WithType(c.Type).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(c.ObservedGeneration).
			WithLastTransitionTime(c.LastTransitionTime))
	if upTo := epochRange(m, epoch); upTo != 0 {
		status.WithDelegatedUpToEpoch(upTo)
	}
	return computeac.Machine(m.Name, m.Namespace).
		WithUID(m.UID).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(status)
}

// AwaitingSourceAnswer is the Recovery condition of an epoch whose recovery
// trigger waits for the operator (a Manual policy, or a source instance gone,
// whose policy is unknown) while a migration's rollback waits for the
// source's answer for the endpoint it was handed: the target is kept, as the
// source may have handed the Machine over. The operator's annotation fences
// the epoch with the kept target and moves the Machine on; a late Succeeded
// from the source rolls the migration forward instead.
func AwaitingSourceAnswer(epoch int64, trigger runtimev1alpha1.FenceReason, sourceGone bool) metav1.Condition {
	why := fmt.Sprintf("the recovery policy is %s", computev1alpha1.RecoveryPolicyManual)
	if sourceGone {
		why = "its instance is gone, so its recovery policy is unknown"
	}
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d is not recovered (%s), and a migration's rollback waits for the source's answer, keeping its target; %s: annotate %s=%d to fence the epoch and the target and recover",
			epoch, trigger, why, computev1alpha1.AnnotationRecover, epoch),
	}
}

// NoHostFits is the Recovery condition of an epoch whose copy no host of its
// cell takes, and hosts of which rejected it for want of room (see
// RejectedEverywhere): those never take it at this epoch, so it waits for
// added capacity or the operator's annotation, which moves the Machine to a
// new epoch with new ids. why is the cell's own word, its HostScheduled
// message.
func NoHostFits(epoch int64, cell, why string) metav1.Condition {
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("no host of cell %s can fit epoch %d (%s): add capacity to the cell, or annotate %s=%d to move the Machine to a new epoch",
			cell, epoch, why, computev1alpha1.AnnotationRecover, epoch),
	}
}

// AwaitingExclusion is the Recovery condition of an epoch whose recovery
// (any trigger, any policy, the operator's annotation too) would fence it
// while a cell it is placed on is Lost: nothing fences or recovers it until
// the operator confirms the exclusion of that loss on the cell (M2).
func AwaitingExclusion(epoch int64, cell, loss string) metav1.Condition {
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingExclusion,
		Message: fmt.Sprintf("epoch %d is not recovered: cell %s is Lost (loss %s); confirm exclusion to recover: annotate the ComputeCell %s=%s",
			epoch, cell, loss, computev1alpha1.AnnotationExclusionConfirmed, loss),
	}
}
