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
// what is still missing. host is the last one that central knows the VM on, if any.
func Fencing(f *runtimev1alpha1.Fence, host string) metav1.Condition {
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
	msg += WaitsForExclusion(f, host)
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: msg}
}

// AwaitingCell is the Recovery condition of an epoch that is lost with its host and is not
// ended yet, for what its cell says or cannot say.
func AwaitingCell(epoch int64, a *awaitingCell) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonFencing,
		Message: fmt.Sprintf("epoch %d is not recovered yet: %v. An operator can annotate %s=%d to have it cut off now", epoch, a, computev1alpha1.AnnotationRecover, epoch)}
}

// TooManyAddresses is the Recovery condition of an epoch whose Fence cannot name all the
// addresses that its Lost cell states of its hosts. An operator has to say which there are.
func TooManyAddresses(e *tooManyAddresses) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d is not fenced: %v. Remove those that no host of the cell has from status.hosts of the ComputeCell and from status.hostAddresses of its MachineInstances", e.epoch, e)}
}

// WaitsForExclusion says, to be appended to a message, that f waits until an
// operator confirms the exclusion of its host, what is missing, and how to
// confirm it; "" if it does not. An enforcer that waits for it is Failed and
// names the annotation (M5 contracts, 12.3 and 12.4); one that failed for
// another reason needs no word of an operator's. host is the one that the VM was last
// known on, if any.
func WaitsForExclusion(f *runtimev1alpha1.Fence, host string) string {
	const confirmed = runtimev1alpha1.AnnotationHostExclusionConfirmed
	_, failed := Unenforced(f)
	if !f.Spec.HostExclusionRequired || f.Spec.CellLost || strings.TrimSpace(f.Annotations[confirmed]) != "" ||
		!slices.ContainsFunc(failed, func(e runtimev1alpha1.FenceEnforcerStatus) bool { return strings.Contains(e.Message, confirmed) }) {
		return ""
	}
	var enforced []string
	for _, e := range f.Status.Enforcers {
		if runtimev1alpha1.Enforced(f, e.Name) {
			enforced = append(enforced, e.Name)
		}
	}
	cut := ""
	if len(enforced) > 0 {
		cut = " Cut off already: " + strings.Join(enforced, ", ") + "."
	}
	if len(f.Spec.HostAddresses) == 0 && f.Spec.Reason == runtimev1alpha1.FenceReasonManual {
		on := "its host"
		if host != "" {
			on = "host " + host
		}
		return fmt.Sprintf("; the Fence %s/%s names no address of a lost host, and the VM may still run on %s.%s Nothing goes on until somebody has ended the VM there: power that host off or reboot it. "+
			"Nothing checks that, so make sure of it, and only then annotate that Fence %s=<evidence>. (A VM on a host that works moves with %s, without any of this)",
			f.Namespace, f.Name, on, cut, confirmed, computev1alpha1.AnnotationReschedule)
	}
	named := "no address of that host"
	if len(f.Spec.HostAddresses) > 0 {
		named = "only its addresses " + strings.Join(f.Spec.HostAddresses, ", ")
	}
	return fmt.Sprintf("; the Fence %s/%s waits for the exclusion of the lost host, where the VM may still run, and names %s: once the host is off, rebooted or disconnected, annotate that Fence %s=<evidence>.%s",
		f.Namespace, f.Name, named, confirmed, cut)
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

// MemoryDroppedMessage says why such a Machine starts anew.
const MemoryDroppedMessage = "a live migration's target lacks some of its guest's memory or writes, so the Machine starts from its volumes"

// lastWrites is what a guest may miss once the host that it was on did not say that every
// write arrived.
const lastWrites = "The Machine starts from its volumes, and the last writes that its guest was told are done may be missing"

// CutOffMessage says what became of an epoch that was given up on host, which did not know
// whether every write arrived, or was cut off at a handover before it said so
// (FenceReasonReleaseUnsure). host is "" if it is not known.
func CutOffMessage(host string) string { return cutOff(host) + lastWrites }

// CutOffForGoodMessage is CutOffMessage of a Machine that is being deleted: nothing starts
// from its volumes, but those that are kept may be used by another one.
func CutOffForGoodMessage(host string) string {
	return cutOff(host) + "The last writes that its guest was told are done may be missing in the volumes that are kept"
}

func cutOff(host string) string {
	who := "its host"
	if host != "" {
		who = "host " + host
	}
	return who + " did not confirm that every write arrived, and was cut off from the volumes. "
}

// NotLiveMessage says what became of a live migration whose guest does not go on at its
// target, for want of its source's word: from host from to host to, "" if not known.
func NotLiveMessage(from, to string) string {
	msg, who := "the live migration", "the source's host"
	if from != "" {
		msg, who = msg+" from host "+from, "host "+from
	}
	if to != "" {
		msg += " to host " + to
	}
	return msg + " did not bring the guest's memory along: " + who + " did not confirm that every write arrived, and is cut off from what it still held. " + lastWrites
}

// AwaitingOperator is the Recovery condition of a fenced epoch that is held for the
// operator's annotation (FenceThenHold).
func AwaitingOperator(epoch int64, why Ending) metav1.Condition {
	return metav1.Condition{
		Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonAwaitingOperator,
		Message: fmt.Sprintf("epoch %d is fenced (%s): an operator can annotate %s=%d to recover",
			epoch, why, computev1alpha1.AnnotationRecover, epoch),
	}
}

// HostsLost is the Recovery condition of m while the host of its epoch is lost and the
// cell holds every recovery back, as too many of its hosts are. why is the cell's own
// word.
func HostsLost(m *computev1alpha1.Machine, why string) metav1.Condition {
	const annotation = computev1alpha1.AnnotationReschedule
	msg := fmt.Sprintf("epoch %d is not recovered: %s", m.Status.Epoch, why)
	if !strings.Contains(why, annotation) { // a cell that recovers the Machine itself says it
		msg += fmt.Sprintf(". Or an operator can annotate the Machine in central with a new value of %s, which cuts it off there", annotation)
	}
	if v, ok := m.Annotations[annotation]; ok && (m.Status.Reschedule == nil || !m.Status.Reschedule.WhileHeld) {
		msg += fmt.Sprintf("; its value %q does not, as it was set before that", v)
	}
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonHostsLost, Message: msg}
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

// Ended is how an epoch ended: "fenced (HostLost)" or "released (Terminated)",
// and since when.
type Ended struct {
	Epoch int64
	How   string
	At    metav1.Time
	// Unsure: it was fenced as its host did not know whether every write arrived.
	Unsure bool
	// Host is that host, "" if it is not known any more.
	Host string
}

// lost is what is to be said of e beside how it ended, "" for nothing.
func (e Ended) lost() string {
	if !e.Unsure {
		return ""
	}
	return "; " + CutOffMessage(e.Host)
}

func fencedBy(f *runtimev1alpha1.Fence) Ended {
	return Ended{Epoch: f.Spec.Epoch, How: fmt.Sprintf("fenced (%s)", f.Spec.Reason), At: f.CreationTimestamp,
		Unsure: f.Spec.Reason == runtimev1alpha1.FenceReasonReleaseUnsure}
}

func releasedBy(rel *computev1alpha1.MachineRelease) Ended {
	return Ended{Epoch: rel.Epoch, How: fmt.Sprintf("released (%s)", rel.Reason), At: rel.Since}
}

// AdvancingTo is the Recovery condition once an epoch ended and the Machine
// moved to epoch to: the next one an attempt has not burned (see NextEpoch).
func AdvancingTo(e Ended, to int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonAdvancing,
		Message: fmt.Sprintf("epoch %d is %s; the Machine moved to epoch %d%s", e.Epoch, e.How, to, e.lost())}
}

// BackingOff is the Recovery condition while the Machine, whose epoch ended,
// waits until next before it advances again (see NextAdvance), to epoch to: the
// epoch the advance sets (see NextEpoch), past any an attempt burned.
func BackingOff(e Ended, next time.Time, to int64) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonBackingOff,
		Message: fmt.Sprintf("epoch %d is %s; the Machine advanced moments ago and backs off: it moves to epoch %d at %s%s",
			e.Epoch, e.How, to, next.UTC().Format(time.RFC3339), e.lost())}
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
// (any trigger, the operator's annotation too) would fence it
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
