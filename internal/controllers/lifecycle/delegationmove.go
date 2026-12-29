// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// ineligibleRetry is how soon a Machine whose next epoch cannot be delegated
// is looked at again without an event.
const ineligibleRetry = 15 * time.Second

// moveDelegated handles a planned move of the delegated Machine m, whose
// assignment is a. The operator asks for one, or its cell, which has no place for
// it on another host (NoPlaceInCell). It takes the same course as
// any: an instance above the epoch only holds the next place, beside the
// assignment. A live one goes on as moveLive says. For an offline one the machine is
// then stopped, by the assignment's power; once it reports that, or that its host had its
// time for it, stopped is true, and the caller ends the delegation, which its cell then
// releases, or cuts off. Until then the attempt can be given up, for one of RollbackCause's reasons. After it the
// Machine takes its next range, whose first run gets the place that is held.
//
// handled is false when the pass goes on. recovery is why the epoch must end
// otherwise, "" for nothing.
func (r *Reconciler) moveDelegated(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, recovery Ending) (stopped bool, res ctrl.Result, handled bool, err error) {
	st := m.Status.Migration
	if computev1alpha1.MigrationActive(st) {
		switch {
		case st.TargetEpoch <= m.Status.Epoch:
			res, err = r.switchedOver(ctx, m, a, recovery)
			return false, res, err != nil || !res.IsZero(), err
		case st.Mode == computev1alpha1.MigrationModeLive:
			res, err = r.moveLive(ctx, m, a, recovery)
			return false, res, true, err
		case st.Phase == computev1alpha1.MigrationPhaseRollingBack:
			res, err = r.finishRollback(ctx, m, recovery)
			return false, res, true, err
		}
		stopped, res, err = r.stopForPlace(ctx, m, a, recovery)
		return stopped, res, !stopped, err
	}

	req := Requested(m, a)
	if req == nil {
		return false, ctrl.Result{}, false, r.clearWaiting(ctx, m)
	}
	if recovery != "" || recovering(m) {
		if rolledBackAt(m, st) {
			return false, ctrl.Result{}, false, nil
		}
		res, err := r.setMigration(ctx, m, st, ptr.To(MigrationBlocked(fmt.Sprintf("epoch %d is being recovered", m.Status.Epoch))))
		return false, res, !res.IsZero(), err
	}
	offline := ModeAllowed(a, computev1alpha1.MigrationModeOffline)
	if wait := r.retryAt(st, m.Status.Epoch, offline).Sub(r.now()); wait > 0 {
		return false, ctrl.Result{RequeueAfter: wait}, true, nil
	}
	blocked, mode, offlineReason := req.Blocked, computev1alpha1.MigrationMode(""), ""
	if blocked == "" && a.Status.State == runtimev1alpha1.InstanceStatePaused && req.Mode != computev1alpha1.MigrationModeOffline {
		blocked = PausedMessage
	}
	if blocked == "" {
		refusal, wait, err := r.delegatedLiveRefusal(ctx, m, a)
		if err != nil {
			return false, ctrl.Result{}, true, err
		}
		mode, offlineReason, blocked = ChooseMode(req.Mode, refusal, offline, FallsBack(st, m.Status.Epoch, offline), Stopped(m, a))
		if mode == computev1alpha1.MigrationModeLive && wait > 0 {
			res, err := r.setMigration(ctx, m, st, ptr.To(MigrationHeld("its guest gets a new volume first, which takes a minute at most")))
			if err == nil && res.IsZero() {
				res.RequeueAfter = wait
			}
			return false, res, true, err
		}
	}
	if blocked != "" {
		// The Machine goes on as it is, so the pass does too.
		res, err := r.setMigration(ctx, m, st, ptr.To(MigrationBlocked(blocked)))
		return false, res, !res.IsZero(), err
	}
	if a.Spec.CellRef == nil {
		return false, ctrl.Result{}, true, nil // its placement enqueues m
	}
	if !manualRequest(m) && RescheduleAsked(m, a) {
		cell, err := r.cellOf(ctx, a)
		if err != nil {
			return false, ctrl.Result{}, true, err
		}
		if onLostHost(a, cell) || cellMoves(a) {
			return false, ctrl.Result{}, false, nil // that gives it a new place
		}
	}
	res, err = r.startAttempt(ctx, m, a, *req, mode, offlineReason)
	return false, res, true, err
}

// cellMoves reports whether the cell of the assignment a says that it recovers or moves
// the Machine itself. NoPlaceInCell is no move: it has nowhere to go there.
func cellMoves(a *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason != runtimev1alpha1.ReasonNoPlaceInCell
}

// ExecutionFieldManager owns Machine.status.executionEpoch and responsible, and the
// condition EvictionRequested.
const ExecutionFieldManager = FieldManager + "-execution"

// showExecution shows in m's status.executionEpoch the epoch of the execution
// a's cell reported last, and in status.responsible who has m. p is the assignment that a
// live migration to another cell prepared, if any. EvictionRequested says that m's own controller is to evict it
// (evictionRequested). They are observations: nothing is decided by them.
func (r *Reconciler) showExecution(ctx context.Context, m *computev1alpha1.Machine, a, p *runtimev1alpha1.MachineInstance) error {
	var epoch int64
	if a.Status.Execution != nil {
		epoch = a.Status.Execution.Epoch
	}
	responsible := Responsible(m, a, p)
	responsible.Since = ptr.To(metav1.NewTime(r.now()).Rfc3339Copy())
	if was := m.Status.Responsible; was != nil && was.SinceEpoch == responsible.SinceEpoch && was.Since != nil {
		responsible.Since = was.Since
	}
	evict, err := r.evictionRequested(ctx, m, a)
	if err != nil {
		return err
	}
	shown := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionEvictionRequested)
	if m.Status.ExecutionEpoch == epoch && apiequality.Semantic.DeepEqual(shown, evict) && apiequality.Semantic.DeepEqual(m.Status.Responsible, responsible) {
		return nil
	}
	status := computeac.MachineStatus().WithResponsible(computeac.MachineResponsibility().WithName(responsible.Name).
		WithMovingTo(responsible.MovingTo).WithSinceEpoch(responsible.SinceEpoch).WithSince(*responsible.Since))
	if epoch != 0 {
		status.WithExecutionEpoch(epoch)
	}
	if evict != nil {
		status.WithConditions(metav1ac.Condition().WithType(evict.Type).WithStatus(evict.Status).WithReason(evict.Reason).WithMessage(evict.Message).
			WithObservedGeneration(evict.ObservedGeneration).WithLastTransitionTime(evict.LastTransitionTime))
	}
	obj := computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithResourceVersion(m.ResourceVersion).WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(ExecutionFieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("showing the execution of %s: %w", m.Name, err)
	}
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	m.Status.ExecutionEpoch, m.Status.Responsible = epoch, responsible
	return nil
}

// evictionRequested is EvictionRequested=True for m, whose assignment is a, while its
// evictionStrategy is External and it is to leave: its host, as its cell says, or its cell.
// Else nil. A drained cell moves no Machine by itself, whatever its evictionStrategy.
func (r *Reconciler) evictionRequested(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (*metav1.Condition, error) {
	if m.Spec.EvictionStrategy != computev1alpha1.EvictionStrategyExternal || instance.DelegationEnding(a) {
		return nil, nil
	}
	want := metav1.Condition{Type: computev1alpha1.ConditionEvictionRequested, Status: metav1.ConditionTrue, ObservedGeneration: m.Generation}
	if c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionEvictionRequested); c != nil && c.Status == metav1.ConditionTrue {
		want.Reason, want.Message = c.Reason, c.Message
	} else {
		cell, err := r.cellOf(ctx, a)
		if err != nil || cell == nil || cell.Spec.Lifecycle != computev1alpha1.CellDraining {
			return nil, err
		}
		want.Reason = computev1alpha1.ReasonCellDrain
		want.Message = fmt.Sprintf("cell %s is drained, and waits for the controller of the Machine to replace and delete it", cell.Name)
	}
	want.LastTransitionTime = metav1.NewTime(r.now()).Rfc3339Copy()
	if was := meta.FindStatusCondition(m.Status.Conditions, want.Type); was != nil && was.Status == want.Status {
		want.LastTransitionTime = was.LastTransitionTime
	}
	return &want, nil
}

// ResponsibleCentral is the name of central in a Machine's status.responsible.
const ResponsibleCentral = "central"

// Responsible is who has m, by what its cells reported last: the cell of its assignment a
// from the time every backend has that range until central ends it; nobody, from the time
// that cell gave m up for a live migration until another one has it; and central else, also
// from the time that cell gave m back.
func Responsible(m *computev1alpha1.Machine, a, p *runtimev1alpha1.MachineInstance) *computev1alpha1.MachineResponsibility {
	central := &computev1alpha1.MachineResponsibility{Name: ResponsibleCentral, SinceEpoch: m.Status.Epoch}
	if cellName(a) == "" || instance.DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseActive {
		return central
	}
	if GaveBack(a) {
		return central
	}
	st := m.Status.Migration
	gaveUp := LeftItsCell(a) || a.Status.Execution != nil && a.Status.Execution.Handover != nil && a.Status.Execution.Handover.State == runtimev1alpha1.HandoverSending
	if tookOver(st, p) {
		return &computev1alpha1.MachineResponsibility{Name: cellName(p), SinceEpoch: p.Spec.Epoch + 1}
	}
	has := &computev1alpha1.MachineResponsibility{Name: cellName(a), SinceEpoch: a.Spec.Epoch + 1}
	switch {
	case gaveUp && !computev1alpha1.MigrationActive(st): // central decided, perhaps without another word of its cell
		return central
	case LeftItsCell(a), computev1alpha1.MigrationActive(st) && handover(a, st.AttemptID) == runtimev1alpha1.HandoverSending:
		has.Name, has.MovingTo = "", cellName(p)
	}
	return has
}

// preparedBeside is the assignment that a live migration of m to another cell prepared
// beside the one of m's epoch, nil if there is none.
func (r *Reconciler) preparedBeside(ctx context.Context, m *computev1alpha1.Machine) (*runtimev1alpha1.MachineInstance, error) {
	if epoch := instance.PreparedEpoch(m); epoch > m.Status.Epoch {
		return r.assignmentOf(ctx, m, epoch)
	}
	return nil, nil
}
