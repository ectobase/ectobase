// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// MigrationProgress is the Migration condition of the attempt st in
// progress: False, with its phase as the reason, and its message carried.
// An offline attempt's phases name why Auto went Offline, if it did.
func MigrationProgress(st *computev1alpha1.MachineMigrationStatus) metav1.Condition {
	var msg string
	switch st.Phase {
	case computev1alpha1.MigrationPhasePreparing:
		msg = fmt.Sprintf("preparing epoch %d on a target host", st.TargetEpoch)
		if st.OfflineReason != "" {
			msg += " (offline, " + st.OfflineReason + ")"
		}
	case computev1alpha1.MigrationPhaseMigrating:
		msg = fmt.Sprintf("migrating live to epoch %d", st.TargetEpoch)
	case computev1alpha1.MigrationPhaseSwitchingOver:
		mode := strings.ToLower(string(st.Mode))
		if st.OfflineReason != "" {
			mode += ", " + st.OfflineReason
		}
		msg = fmt.Sprintf("switching over to epoch %d (%s)", st.TargetEpoch, mode)
	case computev1alpha1.MigrationPhaseRollingBack:
		msg = fmt.Sprintf("rolling back epoch %d", st.TargetEpoch)
		if st.HandedOff != "" {
			msg += fmt.Sprintf(", waiting for the source to report its migration to %s (attempt %s)", st.HandedOff, st.AttemptID)
		}
	case computev1alpha1.MigrationPhaseStopping:
		msg = fmt.Sprintf("stopping epoch %d to move it offline to epoch %d", st.SourceEpoch, st.TargetEpoch)
		if st.OfflineReason != "" {
			msg += " (" + st.OfflineReason + ")"
		}
	}
	if st.Message != "" {
		msg += ": " + st.Message
	}
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: string(st.Phase), Message: msg}
}

// MigrationWaiting is MigrationProgress of the attempt st, whose target is target (nil
// while it is not there). While st prepares and no host takes the target, it says why,
// in the scheduler's words, which it follows: it changes when they do.
func MigrationWaiting(st *computev1alpha1.MachineMigrationStatus, target *runtimev1alpha1.MachineInstance) metav1.Condition {
	c := MigrationProgress(st)
	if target == nil || target.Status.Host != "" || st.Phase != computev1alpha1.MigrationPhasePreparing {
		return c
	}
	why := meta.FindStatusCondition(target.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
	if why == nil {
		why = meta.FindStatusCondition(target.Status.Conditions, runtimev1alpha1.ConditionScheduled)
	}
	if why != nil && why.Status == metav1.ConditionFalse {
		c.Message += fmt.Sprintf("; no place for the target yet: %s: %s", why.Reason, why.Message)
	}
	return c
}

// StoppingMessage says what the offline attempt st waits for before it releases
// the epoch: the guest's own shutdown, which has no limit. Until then the
// migration can be taken back.
func StoppingMessage(st *computev1alpha1.MachineMigrationStatus) string {
	msg := "waiting for the guest to shut down"
	if st.SourceHost != "" {
		msg += " on host " + st.SourceHost
	}
	return msg
}

// SourceCannotAnswer returns why the source of a rollback waiting for its
// answer, source (nil if gone) at epoch, can give none, naming the recover
// annotation that moves the Machine on, or "" while it can. A gone source
// instance reports nothing. Nor does one its computelet holds (Ready=False
// Superseded, or Invalid at its generation, as computelet.Held decides): the
// computelet calls its host no more, so no answer for the withdrawn endpoint
// comes. Neither shows a recovery trigger of its own.
func SourceCannotAnswer(source *runtimev1alpha1.MachineInstance, epoch int64) string {
	var why string
	switch c := readyOf(source); {
	case source == nil:
		why = "the source instance is gone"
	case c == nil || c.Status != metav1.ConditionFalse:
		return ""
	case c.Reason == runtimev1alpha1.ReasonSuperseded,
		c.Reason == runtimev1alpha1.ReasonInvalid && c.ObservedGeneration == source.Generation:
		why = fmt.Sprintf("the source instance is held (%s), so its computelet reports no more", c.Reason)
	default:
		return ""
	}
	return fmt.Sprintf("%s, and only its report could tell whether the Machine was handed over: an operator can annotate %s=%d to recover the Machine",
		why, computev1alpha1.AnnotationRecover, epoch)
}

// readyOf returns inst's Ready condition, nil if it has none or inst is nil.
func readyOf(inst *runtimev1alpha1.MachineInstance) *metav1.Condition {
	if inst == nil {
		return nil
	}
	return meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
}

// MigrationBlocked is the Migration condition of a Machine asked to migrate
// that cannot: why names the level that refuses.
func MigrationBlocked(why string) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonBlocked, Message: why}
}

// MigrationQueued is the Migration condition of a Machine waiting for its turn:
// busy Machines of cell leave a draining host already, at most limit at once.
func MigrationQueued(cell string, busy, limit int) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonQueued,
		Message: fmt.Sprintf("%d Machines of cell %s leave a draining host already, at most %d at once", busy, cell, limit)}
}

// MigrationHeld is the Migration condition of a Machine that is to move live, but waits
// before that for why (see SourceNotTrusted).
func MigrationHeld(why string) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonQueued, Message: "waiting to move live: " + why}
}

// MigrationSucceeded is the Migration condition once the attempt st moved
// the Machine to epoch: it runs there, or, with recovering set, the epoch is
// being recovered, which only recovery handles after the commit point. Its
// message starts with the attempt's mode and, if Auto went Offline, why. One of an
// offline attempt ends with what st said as it switched over: that the source was cut off,
// and what may be missing.
func MigrationSucceeded(st *computev1alpha1.MachineMigrationStatus, epoch int64, recovering Ending) metav1.Condition {
	mode := strings.ToLower(string(st.Mode))
	if st.OfflineReason != "" {
		mode += " (" + st.OfflineReason + ")"
	}
	msg := fmt.Sprintf("%s: the Machine runs at epoch %d", mode, epoch)
	if recovering != "" {
		msg = fmt.Sprintf("%s: switched over to epoch %d, which is being recovered (%s)", mode, epoch, recovering)
	}
	if st.Mode == computev1alpha1.MigrationModeOffline && st.Phase == computev1alpha1.MigrationPhaseSwitchingOver && st.Message != "" {
		msg += "; " + st.Message
	}
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonSucceeded, Message: msg}
}

// MigrationRolledBack is the Migration condition once an attempt rolled back
// for cause.
func MigrationRolledBack(cause string) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonRolledBack, Message: cause}
}

// MigrationStatus returns the Machine status MigrationFieldManager owns,
// whole: status.migration st (nil: none) and the Migration condition c (nil:
// none), stamped with m's generation and keeping its lastTransitionTime while
// its status holds. The apply carries m's UID and resourceVersion, so an
// attempt computed from a stale read never lands. It returns nil when m
// already shows exactly that.
func MigrationStatus(m *computev1alpha1.Machine, st *computev1alpha1.MachineMigrationStatus, c *metav1.Condition, now metav1.Time) *computeac.MachineApplyConfiguration {
	prev := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration)
	var stamped *metav1.Condition
	if c != nil {
		s := stampMigration(m, *c, prev, now)
		stamped = &s
	}
	if apiequality.Semantic.DeepEqual(st, m.Status.Migration) && sameCondition(prev, stamped) {
		return nil
	}
	status := computeac.MachineStatus()
	if st != nil {
		status.WithMigration(migrationApply(st))
	}
	if stamped != nil {
		status.WithConditions(conditionApply(*stamped))
	}
	return computeac.Machine(m.Name, m.Namespace).
		WithUID(m.UID).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(status)
}

// stampMigration completes c as m's Migration condition: its type, m's
// generation, and prev's lastTransitionTime while its status holds.
func stampMigration(m *computev1alpha1.Machine, c metav1.Condition, prev *metav1.Condition, now metav1.Time) metav1.Condition {
	c.Type = computev1alpha1.ConditionMigration
	c.ObservedGeneration = m.Generation
	c.LastTransitionTime = now
	if prev != nil && prev.Status == c.Status {
		c.LastTransitionTime = prev.LastTransitionTime
	}
	return c
}

// sameCondition reports whether a and b say the same, both nil included.
func sameCondition(a, b *metav1.Condition) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Status == b.Status && a.Reason == b.Reason && a.Message == b.Message && a.ObservedGeneration == b.ObservedGeneration
}

// EpochStatus returns the Machine status FieldManager owns with epoch: the
// commit point of a migration (spec §3.7.2, §3a.4), and with it, in the same
// write, what goes with the epoch (see ownStatus). It carries the Recovery
// condition exactly as m shows it, since FieldManager owns it too and a
// migration changes nothing recovery reported. The apply carries m's UID and
// resourceVersion.
func EpochStatus(m *computev1alpha1.Machine, epoch int64) *computeac.MachineApplyConfiguration {
	status := ownStatus(m, epoch)
	if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery); c != nil {
		status.WithConditions(conditionApply(*c))
	}
	return guarded(m, status)
}

// migrationApply returns st as an apply configuration; its zero fields are
// left out, which removes them under the manager that owned them.
func migrationApply(st *computev1alpha1.MachineMigrationStatus) *computeac.MachineMigrationStatusApplyConfiguration {
	a := computeac.MachineMigrationStatus()
	if st.TargetEpoch != 0 {
		a.WithTargetEpoch(st.TargetEpoch)
	}
	if st.Phase != "" {
		a.WithPhase(st.Phase)
	}
	if st.Mode != "" {
		a.WithMode(st.Mode)
	}
	if st.OfflineReason != "" {
		a.WithOfflineReason(st.OfflineReason)
	}
	if st.Trigger != "" {
		a.WithTrigger(st.Trigger)
	}
	if st.TargetCell != "" {
		a.WithTargetCell(st.TargetCell)
	}
	if st.TargetHost != "" {
		a.WithTargetHost(st.TargetHost)
	}
	if st.SourceHost != "" {
		a.WithSourceHost(st.SourceHost)
	}
	if st.SourceCell != "" {
		a.WithSourceCell(st.SourceCell)
	}
	if st.StartTime != nil {
		a.WithStartTime(*st.StartTime)
	}
	if st.Message != "" {
		a.WithMessage(st.Message)
	}
	if st.AttemptID != "" {
		a.WithAttemptID(st.AttemptID)
	}
	if st.HandedOff != "" {
		a.WithHandedOff(st.HandedOff)
	}
	if st.TargetLost {
		a.WithTargetLost(true)
	}
	if st.DurableWrites {
		a.WithDurableWrites(true)
	}
	if st.LastAttemptEpoch != 0 {
		a.WithLastAttemptEpoch(st.LastAttemptEpoch)
	}
	if st.SourceEpoch != 0 {
		a.WithSourceEpoch(st.SourceEpoch)
	}
	if st.LiveAttempts != 0 {
		a.WithLiveAttempts(st.LiveAttempts)
	}
	if st.TargetTimedOut {
		a.WithTargetTimedOut(true)
	}
	if u := st.Unplaced; u != nil {
		a.WithUnplaced(computeac.MigrationUnplaced().WithSince(u.Since).WithAvoidCells(u.AvoidCells...))
	}
	if st.EndTime != nil {
		a.WithEndTime(*st.EndTime)
	}
	return a
}

// conditionApply returns c as an apply configuration.
func conditionApply(c metav1.Condition) *metav1ac.ConditionApplyConfiguration {
	return metav1ac.Condition().
		WithType(c.Type).
		WithStatus(c.Status).
		WithReason(c.Reason).
		WithMessage(c.Message).
		WithObservedGeneration(c.ObservedGeneration).
		WithLastTransitionTime(c.LastTransitionTime)
}
