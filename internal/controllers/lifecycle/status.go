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

// Ended is how an epoch ended: "fenced (CellLost)" or "released (NoRoom)",
// and since when.
type Ended struct {
	Epoch int64
	How   string
	At    metav1.Time
}

func fencedBy(f *runtimev1alpha1.Fence) Ended {
	return Ended{Epoch: f.Spec.Epoch, How: fmt.Sprintf("fenced (%s)", f.Spec.Reason), At: f.CreationTimestamp}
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
// Recovery condition: the end of the epoch's range (see epochRange) and the last
// recovery. An apply that left one out would remove it.
func ownStatus(m *computev1alpha1.Machine, epoch int64) *computeac.MachineStatusApplyConfiguration {
	status := computeac.MachineStatus().WithEpoch(epoch)
	if upTo := epochRange(m, epoch); upTo != 0 {
		status.WithDelegatedUpToEpoch(upTo)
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

// RecoveredStatus returns the Machine status FieldManager owns with the advance
// of m, whose epoch ended, to epoch: RecoveryStatus, with the record of this
// recovery, by which the next one backs off.
func RecoveredStatus(m *computev1alpha1.Machine, e Ended, epoch int64, now metav1.Time) *computeac.MachineApplyConfiguration {
	advanced := m.DeepCopy()
	advanced.Status.LastRecovery = &computev1alpha1.MachineRecoveryRecord{EndedAt: e.At, AdvancedAt: now.Rfc3339Copy()}
	return RecoveryStatus(advanced, epoch, AdvancingTo(e, epoch), now)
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
