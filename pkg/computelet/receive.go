// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// ReceiveAttempt is the attempt the migration target inst receives (its
// spec.migration.receiveAttemptID), which its PrepareMigration and Promote
// name; "" when it names none.
func ReceiveAttempt(inst *runtimev1alpha1.MachineInstance) string {
	if inst.Spec.Migration == nil {
		return ""
	}
	return inst.Spec.Migration.ReceiveAttemptID
}

// ExecutionLost reports whether the host reports m's execution state
// definitively gone: its receive LOST, or its execution_state
// EXECUTION_STATE_LOST ([af] §4.22.2, "The recovery path"). It is never
// inferred from a machine that is merely absent or unreadable.
func ExecutionLost(m *machinev1alpha1.Machine) bool {
	return m.GetReceive().GetState() == machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_LOST ||
		m.GetExecutionState() == machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST
}

// ReceivedAttempt is the attempt m reports received, "" for none: a receive
// RECEIVED_PAUSED or PROMOTING (paused until its runtime Promote resumes it,
// [af] §4.22.2), or PROMOTED by an earlier Promote of this computelet. The
// machine is then the received target of that attempt, accounted as its
// copy's (CompletionConditions.Accounted).
func ReceivedAttempt(m *machinev1alpha1.Machine) string {
	switch r := m.GetReceive(); r.GetState() {
	case machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED,
		machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTING,
		machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTED:
		return r.GetAttemptId()
	}
	return ""
}

// barPromote journals the runtime Promote of key as Failed for good without
// making it, for reason (see Journal.PromoteBarred), and returns the error that
// ends the pass.
func (r *instanceReconciler) barPromote(key JournalKey, reason, why string) error {
	if err := r.journal.BarPromote(key, reason, why+"; no Promote is made"); err != nil {
		return fmt.Errorf("journalling that %s is not promoted: %w", key.describe(), err)
	}
	return fmt.Errorf("%w: %s", promoteBarred(reason), why)
}

// promoteBarred is the error of a Promote barred for reason.
func promoteBarred(reason string) error {
	if reason == ReasonMemoryDropped {
		return errMemoryDropped
	}
	return errExecutionStateLost
}

// prepareOutcome is the journal's outcome of the PrepareMigration of ref for
// attempt answered err (design §4.19, the PrepareMigration row): Completed
// on OK; for an error the host answered, the receive GetMachine reports
// decides: one of the attempt was prepared (Completed), none was not
// (Failed), and an unreadable machine leaves it Uncertain; an unanswered
// call is Uncertain.
func (r *instanceReconciler) prepareOutcome(ctx context.Context, ref *machinev1alpha1.MachineRef, attempt string, err error) JournalState {
	state := journalState(err)
	if err == nil || state != JournalFailed || sessionRefused(err) {
		return state
	}
	m, gerr := r.existingMachine(ctx, ref)
	switch {
	case gerr != nil:
		return JournalUncertain
	case m.GetReceive().GetAttemptId() == attempt:
		return JournalCompleted
	}
	return JournalFailed
}

// TargetFieldManager is the field manager under which the computelet writes
// a migration target's MigrationTargetReady condition. A manager of its own
// keeps InstanceStatus's apply, which leaves it out, from removing it.
const TargetFieldManager = "ectobase-computelet-target"

// TargetReadyFor is the MigrationTargetReady condition of the target inst,
// prepared, whose machine is m: False/ExecutionStateLost when its host
// reports the received execution state lost (before central's commit; the
// source's outcome then decides, [af] §4.22.2), True/GuestReceived once its host
// has the whole guest of the attempt, and True/TargetPrepared before.
func TargetReadyFor(inst *runtimev1alpha1.MachineInstance, m *machinev1alpha1.Machine) metav1.Condition {
	if ExecutionLost(m) {
		return metav1.Condition{Type: runtimev1alpha1.ConditionMigrationTargetReady, Status: metav1.ConditionFalse,
			Reason: runtimev1alpha1.ReasonExecutionStateLost, Message: fmt.Sprintf("the host reports the received execution state of attempt %s lost: the target is never promoted", ReceiveAttempt(inst))}
	}
	if attempt := ReceivedAttempt(m); attempt != "" && attempt == ReceiveAttempt(inst) {
		return metav1.Condition{Type: runtimev1alpha1.ConditionMigrationTargetReady, Status: metav1.ConditionTrue,
			Reason: runtimev1alpha1.ReasonGuestReceived, Message: fmt.Sprintf("received the guest of attempt %s", attempt)}
	}
	return metav1.Condition{Type: runtimev1alpha1.ConditionMigrationTargetReady, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonTargetPrepared, Message: fmt.Sprintf("prepared to receive attempt %s", ReceiveAttempt(inst))}
}

// TargetReadyStatus returns the status TargetFieldManager owns on inst,
// whole: the condition c, stamped with inst's generation, keeping its
// lastTransitionTime while its status is unchanged. It returns nil when inst
// already shows exactly that.
func TargetReadyStatus(inst *runtimev1alpha1.MachineInstance, c metav1.Condition, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	c.ObservedGeneration, c.LastTransitionTime = inst.Generation, now
	if prev := meta.FindStatusCondition(inst.Status.Conditions, c.Type); prev != nil && prev.Status == c.Status {
		c.LastTransitionTime = prev.LastTransitionTime
		if prev.Reason == c.Reason && prev.Message == c.Message && prev.ObservedGeneration == c.ObservedGeneration {
			return nil
		}
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
		WithConditions(metav1ac.Condition().
			WithType(c.Type).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(c.ObservedGeneration).
			WithLastTransitionTime(c.LastTransitionTime)))
}

// setTargetReady applies inst's MigrationTargetReady condition c (see
// TargetReadyStatus). An instance gone meanwhile is done.
func (r *instanceReconciler) setTargetReady(ctx context.Context, inst *runtimev1alpha1.MachineInstance, c metav1.Condition) error {
	now := metav1.Now()
	obj := TargetReadyStatus(inst, c, now)
	if obj == nil {
		return nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(TargetFieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("writing MigrationTargetReady: %w", err))
	}
	c.ObservedGeneration, c.LastTransitionTime = inst.Generation, now
	meta.SetStatusCondition(&inst.Status.Conditions, c)
	return nil
}

// failTarget reports the error a target's pass ended with (see fail). A
// gate refusal (the destination turned ineligible before the target was
// prepared, [af] §4.8) also turns MigrationTargetReady False with the
// gate's reason: central then does not hand the target off, and rolls the
// attempt back. A target that only waits (gateRefusal.Waits), as every one
// does until its host is authorized, keeps its attempt.
func (r *instanceReconciler) failTarget(ctx context.Context, inst *runtimev1alpha1.MachineInstance, err error) (ctrl.Result, error) {
	if refusal, ok := errors.AsType[*gateRefusal](err); ok && !refusal.Waits && !prepared(inst) {
		if err := r.setTargetReady(ctx, inst, metav1.Condition{Type: runtimev1alpha1.ConditionMigrationTargetReady,
			Status: metav1.ConditionFalse, Reason: refusal.Reason, Message: refusal.Message}); err != nil {
			return ctrl.Result{}, err
		}
	}
	return r.fail(ctx, inst, err)
}
