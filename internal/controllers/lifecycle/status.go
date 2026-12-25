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

// AwaitingHost is the Recovery condition of an epoch whose Fence waits for the end
// of the generation of a lost host. Only the host's cell can end it.
func AwaitingHost(epoch int64, a *awaitingHost) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonFencing,
		Message: fmt.Sprintf("fencing epoch %d: %v. While central does not reach the cell, that waits until the cell is back or declared Lost", epoch, a)}
}

// WaitsForExclusion says, to be appended to a message, that f waits until an
// operator confirms the exclusion of its lost host, what is missing, and how to
// confirm it; "" if it does not. An enforcer that waits for it is Failed and
// names the annotation (M5 contracts, 12.3 and 12.4); one that failed for
// another reason needs no word of an operator's.
func WaitsForExclusion(f *runtimev1alpha1.Fence) string {
	const confirmed = runtimev1alpha1.AnnotationHostExclusionConfirmed
	_, failed := Unenforced(f)
	if !f.Spec.HostExclusionRequired || f.Spec.CellLost || strings.TrimSpace(f.Annotations[confirmed]) != "" ||
		!slices.ContainsFunc(failed, func(e runtimev1alpha1.FenceEnforcerStatus) bool { return strings.Contains(e.Message, confirmed) }) {
		return ""
	}
	named := "no address of that host"
	if len(f.Spec.HostAddresses) > 0 {
		named = "only its addresses " + strings.Join(f.Spec.HostAddresses, ", ")
	}
	for _, h := range f.Spec.LostHosts {
		named += fmt.Sprintf(", and that host %s under generation %s is over", h.Name, h.Generation)
	}
	return fmt.Sprintf("; the Fence %s/%s waits for the exclusion of the lost host and names %s: once the host is off, rebooted or disconnected, annotate that Fence %s=<evidence>",
		f.Namespace, f.Name, named, confirmed)
}

// Releasing is the Recovery condition of an epoch that ended for good for
// reason, while its hosts let go of what it had. waits says who still has to.
func Releasing(epoch int64, reason computev1alpha1.MachineReleaseReason, waits string) metav1.Condition {
	msg := fmt.Sprintf("epoch %d has ended (%s)", epoch, reason)
	if reason == computev1alpha1.ReleaseReasonMemoryDropped {
		msg += ": " + MemoryDroppedMessage
	}
	if waits != "" {
		msg += "; " + waits
	}
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonReleasing, Message: msg}
}

// Stopping is the Recovery condition of a Machine that is being deleted while
// the guest of its epoch, on host, is still to stop.
func Stopping(epoch int64, host string) metav1.Condition {
	where := ""
	if host != "" {
		where = " on host " + host
	}
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonStopping,
		Message: fmt.Sprintf("the Machine is being deleted: stopping its guest%s, which its host ends if it does not shut down in time. If the host does not answer, an operator can annotate %s=%d to cut it off",
			where, computev1alpha1.AnnotationRecover, epoch)}
}

// MemoryDroppedMessage says why a Machine starts anew whatever its class says.
const MemoryDroppedMessage = "a live migration's target lacks some of its guest's memory or writes, so the Machine starts from its volumes, whatever its recovery policy is"

// AwaitingOperator is the Recovery condition while policy, the class's, leaves
// the epoch to the operator's annotation: once it is fenced, or before
// anything was done to it.
func AwaitingOperator(epoch int64, why Ending, policy runtimev1alpha1.RecoveryPolicy, fenced bool) metav1.Condition {
	state := "is not recovered"
	if fenced {
		state = "is fenced"
	}
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d %s (%s); the recovery policy is %s: an operator can annotate %s=%d to recover",
			epoch, state, why, policy, computev1alpha1.AnnotationRecover, epoch),
	}
}

// HostsLost is the Recovery condition of m while the host of its epoch is lost and the
// cell holds every recovery back, as too many of its hosts are. why is the cell's own
// word.
func HostsLost(m *computev1alpha1.Machine, why string) metav1.Condition {
	const annotation = computev1alpha1.AnnotationReschedule
	msg := fmt.Sprintf("epoch %d is not recovered: %s", m.Status.Epoch, why)
	if !strings.Contains(why, annotation) { // a cell that recovers the Machine itself says it
		msg += fmt.Sprintf(". Or an operator can annotate the Machine in central with a new value of %s, which cuts its host off", annotation)
	}
	if v, ok := m.Annotations[annotation]; ok && (m.Status.Reschedule == nil || !m.Status.Reschedule.WhileHeld) {
		msg += fmt.Sprintf("; its value %q does not, as it was set before that", v)
	}
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonHostsLost, Message: msg}
}

// WasOff says, for a Machine that waits for its lost host, that the last word of the
// host was that the guest is off; "" if it was not. That is no proof: a start may have
// reached the host before it was lost.
func WasOff(inst *runtimev1alpha1.MachineInstance) string {
	if inst == nil || inst.Status.State != runtimev1alpha1.InstanceStateStopped {
		return ""
	}
	return "; the host last reported the guest as off, so a recovery most likely ends no running guest of this Machine"
}

// PlacedOnLostCell is the Recovery condition of an epoch placed on cell after
// it was Lost: no victim of the loss, so nothing recovers it automatically,
// and placement is sticky, so it stays there until the cell returns or the
// operator's annotation moves the Machine on.
func PlacedOnLostCell(epoch int64, cell string) metav1.Condition {
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d was placed on cell %s after it was Lost, and stays there: an operator can annotate %s=%d to recover",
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
		Message: fmt.Sprintf("epoch %d is fenced (%s), but its instance is gone, and its recovery policy with it: an operator can annotate %s=%d to recover",
			f.Spec.Epoch, f.Spec.Reason, computev1alpha1.AnnotationRecover, f.Spec.Epoch),
	}
}

// Ended is how an epoch ended: "fenced (HostLost)" or "released (Terminated)",
// and since when.
type Ended struct {
	Epoch int64
	How   string
	At    metav1.Time
}

func fencedBy(f *runtimev1alpha1.Fence) Ended {
	return Ended{Epoch: f.Spec.Epoch, How: fmt.Sprintf("fenced (%s)", f.Spec.Reason), At: f.CreationTimestamp}
}

func releasedBy(rel *computev1alpha1.MachineRelease) Ended {
	return Ended{Epoch: rel.Epoch, How: fmt.Sprintf("released (%s)", rel.Reason), At: rel.Since}
}

// AdvancingTo is the Recovery condition once an epoch ended and the Machine
// moved to epoch to: the next one an attempt has not burned (see NextEpoch).
func AdvancingTo(e Ended, to int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonAdvancing,
		Message: fmt.Sprintf("epoch %d is %s; the Machine moved to epoch %d", e.Epoch, e.How, to)}
}

// BackingOff is the Recovery condition while the Machine, whose epoch ended,
// waits until next before it advances again (see NextAdvance), to epoch to: the
// epoch the advance sets (see NextEpoch), past any an attempt burned.
func BackingOff(e Ended, next time.Time, to int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonBackingOff,
		Message: fmt.Sprintf("epoch %d is %s; the Machine advanced moments ago and backs off: it moves to epoch %d at %s",
			e.Epoch, e.How, to, next.UTC().Format(time.RFC3339))}
}

// Recovered is the Recovery condition once the Machine runs at epoch.
func Recovered(epoch int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonRecovered,
		Message: fmt.Sprintf("the Machine runs at epoch %d", epoch)}
}

// RecoveryStatus returns the Machine status the lifecycle controller owns,
// whole: epoch with what goes with it (see ownStatus), and the Recovery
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
	return guarded(m, ownStatus(m, epoch).WithConditions(conditionApply(c)))
}

// ownStatus is the Machine status FieldManager owns with epoch, but for the
// Recovery condition: the end of the epoch's range (see epochRange), the
// release of m's epoch while it is still that, and the last recovery. An apply
// that left one out would remove it.
func ownStatus(m *computev1alpha1.Machine, epoch int64) *computeac.MachineStatusApplyConfiguration {
	status := computeac.MachineStatus().WithEpoch(epoch)
	if upTo := epochRange(m, epoch); upTo != 0 {
		status.WithDelegatedUpToEpoch(upTo)
	}
	if rel := m.Status.Release; rel != nil && rel.Epoch == epoch {
		status.WithRelease(computeac.MachineRelease().WithEpoch(rel.Epoch).WithReason(rel.Reason).WithSince(rel.Since))
	}
	if last := m.Status.LastRecovery; last != nil {
		status.WithLastRecovery(computeac.MachineRecoveryRecord().WithEndedAt(last.EndedAt).WithAdvancedAt(last.AdvancedAt))
	}
	return status
}

// guarded is the apply of status to the m that was read, and no other.
func guarded(m *computev1alpha1.Machine, status *computeac.MachineStatusApplyConfiguration) *computeac.MachineApplyConfiguration {
	return computeac.Machine(m.Name, m.Namespace).
		WithUID(m.UID).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(status)
}

// ReleaseStatus returns the Machine status FieldManager owns with the release of
// m's epoch for reason. For a migration the Recovery condition stays as it is:
// nothing is recovered. The apply carries m's UID and resourceVersion: whatever
// was decided meanwhile, a rollback above all, comes first.
func ReleaseStatus(m *computev1alpha1.Machine, reason computev1alpha1.MachineReleaseReason, now metav1.Time) *computeac.MachineApplyConfiguration {
	released := m.DeepCopy()
	released.Status.Release = &computev1alpha1.MachineRelease{Epoch: m.Status.Epoch, Reason: reason, Since: now.Rfc3339Copy()}
	if reason == computev1alpha1.ReleaseReasonMigration {
		return EpochStatus(released, m.Status.Epoch)
	}
	return RecoveryStatus(released, m.Status.Epoch, Releasing(m.Status.Epoch, reason, ""), now)
}

// RecoveredStatus returns the Machine status FieldManager owns with the advance
// of m, whose epoch ended, to epoch: RecoveryStatus, with the record of this
// recovery, by which the next one backs off.
func RecoveredStatus(m *computev1alpha1.Machine, e Ended, epoch int64, now metav1.Time) *computeac.MachineApplyConfiguration {
	advanced := m.DeepCopy()
	advanced.Status.LastRecovery = &computev1alpha1.MachineRecoveryRecord{EndedAt: e.At, AdvancedAt: now.Rfc3339Copy()}
	return RecoveryStatus(advanced, epoch, AdvancingTo(e, epoch), now)
}

// AwaitingSourceAnswer is the Recovery condition of an epoch whose recovery
// trigger waits for the operator (a Manual policy, or a source instance gone,
// whose policy is unknown) while a migration's rollback waits for the
// source's answer for the endpoint it was handed: the target is kept, as the
// source may have handed the Machine over. The operator's annotation fences
// the epoch with the kept target and moves the Machine on; a late Succeeded
// from the source rolls the migration forward instead.
func AwaitingSourceAnswer(epoch int64, trigger Ending, source *runtimev1alpha1.MachineInstance) metav1.Condition {
	why := fmt.Sprintf("the recovery policy is %s", PolicyOf(source))
	if source == nil {
		why = "its instance is gone, so its recovery policy is unknown"
	}
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d is not recovered (%s), and a migration's rollback waits for the source's answer, keeping its target; %s: an operator can annotate %s=%d to fence the epoch and the target and recover",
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
		Message: fmt.Sprintf("no host of cell %s can fit epoch %d (%s): add capacity to the cell, or an operator can annotate %s=%d to move the Machine to a new epoch",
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
