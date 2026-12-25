// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// migrate handles m's migration at its epoch N (migration spec §3, §3a),
// whose instance is inst (nil if none), whose recovery trigger is trigger
// ("" if none), and whose Fence is fence (nil if none). handled is false when
// recovery is to go on in this pass: nothing asks for a migration, or a
// recovery holds it back.
func (r *Reconciler) migrate(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, fence *runtimev1alpha1.Fence, trigger Ending) (ctrl.Result, bool, error) {
	st := m.Status.Migration
	if computev1alpha1.MigrationActive(st) {
		res, err := r.drive(ctx, m, inst, trigger)
		return res, true, err
	}
	if err := r.clearEnded(ctx, m, inst); err != nil {
		return ctrl.Result{}, true, err
	}
	req := Requested(m, inst)
	if req == nil || trigger != "" || fence != nil || recovering(m) {
		res, err := r.blockWhileRecovering(ctx, m, inst)
		return res, !res.IsZero(), err
	}
	if wait := r.retryAt(st, m.Status.Epoch).Sub(r.now()); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, true, nil
	}
	if req.Blocked != "" {
		// Invalid migrate annotations (Decision 5): never ignored.
		return r.block(ctx, m, req.Blocked)
	}
	if inst == nil || inst.Status.Host == "" {
		// The instance, and its host's reflection, enqueue the Machine.
		return ctrl.Result{}, true, nil
	}
	if inst.Status.State == runtimev1alpha1.InstanceStatePaused && req.Mode != computev1alpha1.MigrationModeOffline {
		return r.block(ctx, m, PausedMessage)
	}
	refusal, err := r.liveRefusal(ctx, m, inst)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	mode, offlineReason, why := ChooseMode(req.Mode, refusal, ModeAllowed(inst, computev1alpha1.MigrationModeOffline), FallsBack(st, m.Status.Epoch), Stopped(m, inst))
	if mode == "" {
		return r.block(ctx, m, why)
	}
	res, err := r.startAttempt(ctx, m, inst, *req, mode, offlineReason)
	return res, true, err
}

// drive drives m's attempt in progress, whose current epoch's instance is
// inst: to its end once the switchover advanced the epoch, through its
// rollback, or along its live or offline path.
func (r *Reconciler) drive(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, trigger Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	switch {
	case st.TargetEpoch == m.Status.Epoch:
		return r.switchedOver(ctx, m, inst, trigger)
	case st.Phase == computev1alpha1.MigrationPhaseRollingBack:
		return r.finishRollback(ctx, m, inst, trigger)
	case st.Phase == computev1alpha1.MigrationPhaseSwitchingOver:
		// The phase is written, the advance is not yet.
		return r.advanceTo(ctx, m, st.TargetEpoch)
	case st.Mode == computev1alpha1.MigrationModeOffline:
		return r.driveOffline(ctx, m, inst, trigger)
	default:
		return r.driveLive(ctx, m, inst, trigger)
	}
}

// driveLive drives a live attempt before its switchover (migration spec
// §3.4–§3.8), source being the instance of the source epoch (nil if none):
// switch over once the source reports its transfer Succeeded; roll back for
// a cause (see RollbackCause); otherwise wait for the target's endpoint,
// hand it to the source and move to Migrating, and look again at the next
// deadline.
func (r *Reconciler) driveLive(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	a, target, err := r.attempt(ctx, m, source, trigger)
	if err != nil {
		return ctrl.Result{}, err
	}
	if st.Phase == computev1alpha1.MigrationPhaseMigrating && a.SourceSucceeded() {
		return r.switchOver(ctx, m, source.Status.Migration)
	}
	if cause, ok := RollbackCause(a); ok {
		cause.Cell = cellName(target)
		return r.startRollback(ctx, m, source, trigger, cause)
	}
	again := ctrl.Result{RequeueAfter: max(a.Deadline().Sub(a.Now), time.Second)}
	if st.Phase == computev1alpha1.MigrationPhasePreparing && a.Endpoint != "" {
		if held, res, err := r.heldBeforeHandOff(ctx, m, source, target); held || err != nil {
			return cmp.Or(res, again), err
		}
		// The hand-off: the endpoint is recorded (handedOff) with the move to
		// Migrating first, then handed to the source. A rollback from then on
		// keeps the target until the source's outcome for it is known.
		next := *st
		next.Phase, next.HandedOff = computev1alpha1.MigrationPhaseMigrating, a.Endpoint
		if res, err := r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next))); err != nil || !res.IsZero() {
			return res, err
		}
		return again, r.handOff(ctx, source, next.HandedOff, next.AttemptID, "")
	}
	// Waiting for the target's endpoint, or for the source's transfer to the
	// endpoint it was handed: a target whose report changes after the hand-off
	// changes nothing the source was told. The source is handed the recorded
	// endpoint again, idempotently, should the hand-off not have landed.
	if res, err := r.setMigration(ctx, m, st, ptr.To(MigrationWaiting(st, target))); err != nil || !res.IsZero() {
		return res, err
	}
	if st.HandedOff != "" {
		if res, err := r.handOffAgain(ctx, m, source, st.HandedOff, st.AttemptID, ""); err != nil || !res.IsZero() {
			return res, err
		}
	}
	return again, nil
}

// clearEnded clears a target endpoint that inst, the current epoch's
// instance, still shows once m's attempt has ended (migration spec §3.8): a
// withdrawal whose cache did not show the hand-off skipped it, or a recovery
// ended the attempt while it waited for the source's answer. The cache may
// show the attempt ended while the apiserver shows the next one handed off,
// so the Machine is read past the cache first.
func (r *Reconciler) clearEnded(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) error {
	if inst == nil || inst.Spec.Migration == nil || (inst.Spec.Migration.TargetEndpoint == "" && !inst.Spec.Migration.Withdrawn) {
		return nil
	}
	got, err := r.machinePastCache(ctx, m)
	if err != nil || got == nil || computev1alpha1.MigrationActive(got.Status.Migration) {
		return err
	}
	return r.withdraw(ctx, inst, "", "")
}

// switchOver moves m's live attempt to SwitchingOver, then commits it: the
// source reported its transfer Succeeded (report), after which no rollback
// cause counts. What it said of its guest's writes is recorded with the phase,
// as the source's instance goes with its epoch.
func (r *Reconciler) switchOver(ctx context.Context, m *computev1alpha1.Machine, report *runtimev1alpha1.InstanceMigrationStatus) (ctrl.Result, error) {
	next := *m.Status.Migration
	next.Phase, next.Message, next.DurableWrites = computev1alpha1.MigrationPhaseSwitchingOver, "", report.DurableWrites
	if res, err := r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next))); err != nil || !res.IsZero() {
		return res, err
	}
	return r.advanceTo(ctx, m, next.TargetEpoch)
}

// driveOffline drives an offline attempt that has released nothing yet
// (migration spec §3a). Its target gets a place first; until then the source runs
// on, and an attempt that finds none ends without having touched it. Then the
// source, which the instance controller powers off, has as long as it takes to
// report that its guest stopped, and its epoch is released. From then on
// advanceReleased drives it forward. The release and a rollback are writes
// guarded by the same resourceVersion, so only one of them lands.
//
// A guest that stands still since a live migration failed has nothing to lose:
// if there is no place for it now, however late the schedulers say so, it goes on all
// the same, and its own room may be the one that it gets.
func (r *Reconciler) driveOffline(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending) (ctrl.Result, error) {
	stopped, res, err := r.stopForPlace(ctx, m, source, trigger)
	if err != nil || !stopped {
		return res, err
	}
	return r.release(ctx, m, computev1alpha1.ReleaseReasonMigration)
}

// fencedPastCache reports whether the apiserver shows a Fence under the name
// of m's epoch's, even one the pass cannot tell is m's.
func (r *Reconciler) fencedPastCache(ctx context.Context, m *computev1alpha1.Machine) (bool, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: FenceName(m, m.Status.Epoch)}, f); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("reading the fence of epoch %d: %w", m.Status.Epoch, err)
	}
	return true, nil
}

// awaitOutcome drives a live rollback after the hand-off, while the source's
// answer for the endpoint it was handed (status.migration.handedOff) is not
// known: the target is kept meanwhile (instance.KeptTarget). It withdraws the
// endpoint, still naming it (spec.migration.withdrawn), so the source's
// computelet cancels a migration to it that runs and answers for it, and it
// records a target it sees Lost while the target can still be read. Then, by
// HandOffOutcome:
//   - Succeeded: the attempt rolls forward, whatever its cause. A source that
//     handed the Machine over never runs again; the target is the only copy.
//     A target whose host or cell is Lost is then recovered at the new epoch
//     as any other
//   - None (Failed or Cancelled): handedOff is cleared, so the target goes,
//     and the rollback goes on
//   - Unknown: it waits, for as long as it takes. Neither silence nor time is
//     an answer: a source that cannot answer is in trouble, and the recovery
//     its lost host or cell triggers ends the wait (as does the recover
//     annotation, should the source instance be gone or held: the message
//     names it, see SourceCannotAnswer). That recovery first creates the
//     Fence of the epoch while the target is kept, so it covers the target
//     (see fenceBeforeEnd); once a Fence exists, nothing rolls forward. One
//     from a machine that ended on a host that is alive releases the epoch,
//     and the target with it
func (r *Reconciler) awaitOutcome(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	if source != nil {
		if err := r.withdraw(ctx, source, st.HandedOff, st.AttemptID); err != nil {
			return ctrl.Result{}, err
		}
	}
	next := *st
	if !st.TargetLost {
		target, err := r.currentInstance(ctx, m, st.TargetEpoch)
		if err != nil {
			return ctrl.Result{}, err
		}
		lost, err := r.targetLost(ctx, target)
		if err != nil {
			return ctrl.Result{}, err
		}
		next.TargetLost = lost != ""
	}
	if trigger != "" {
		// A Fence of the epoch, once the apiserver shows one, covers the kept
		// target (see fenceBeforeEnd): the target must then never become the
		// Machine's epoch, so a Succeeded report no longer rolls forward.
		fenced, err := r.fencedPastCache(ctx, m)
		if err != nil {
			return ctrl.Result{}, err
		}
		if fenced {
			return r.endMigration(ctx, m, MigrationRolledBack(st.Message))
		}
	}
	switch HandOffOutcome(st.HandedOff, st.AttemptID, source) {
	case OutcomeSucceeded:
		return r.switchOver(ctx, m, source.Status.Migration)
	case OutcomeNone:
		next.HandedOff = ""
		if res, err := r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next))); err != nil || !res.IsZero() {
			return res, err
		}
		return r.finishRollback(ctx, m, source, trigger)
	}
	c := MigrationProgress(&next)
	if why := SourceCannotAnswer(source, m.Status.Epoch); why != "" {
		c.Message += "; " + why
	}
	if trigger != "" {
		if trigger.Releases() {
			// The target goes with the epoch, and must never become the
			// Machine's: once this is written, no answer rolls forward.
			if res, err := r.release(ctx, m, computev1alpha1.MachineReleaseReason(trigger)); err != nil || !res.IsZero() {
				return res, err
			}
		} else if res, ok, err := r.fenceBeforeEnd(ctx, m, trigger); err != nil || !ok {
			return res, err
		}
		return r.endMigration(ctx, m, MigrationRolledBack(st.Message))
	}
	// The source's report, and a trigger, enqueue m.
	return r.setMigration(ctx, m, &next, &c)
}

// fenceBeforeEnd creates the Fence of m's epoch for trigger before a
// recovery ends a rollback that waits for the source's outcome
// (terminated-recovery spec §2), while the target is still kept, so that the
// Fence covers the target's grants too (see CoversEpoch): a target that may
// run the guest is cut off before the next epoch is staged, and its holders
// are revoked with the source's. awaitOutcome calls it only where the
// recovery fences (see Decide). ok reports whether the rollback may end
// now; otherwise res says when to look again.
func (r *Reconciler) fenceBeforeEnd(ctx context.Context, m *computev1alpha1.Machine, trigger Ending) (res ctrl.Result, ok bool, err error) {
	if err := r.holdDeletion(ctx, m); errors.Is(err, errStaleMachine) {
		return ctrl.Result{RequeueAfter: staleRetry}, false, nil
	} else if err != nil {
		return ctrl.Result{}, false, err
	}
	f, err := r.createFence(ctx, m, m.Status.Epoch, runtimev1alpha1.FenceReason(trigger))
	var held *awaitingExclusion
	var cell *awaitingCell
	var back *awaitingReturn
	switch {
	case errors.Is(err, errForeignFence):
		return ctrl.Result{RequeueAfter: foreignRetry}, false, nil
	case errors.As(err, &held):
		// The rollback keeps waiting for the source's outcome.
		return ctrl.Result{RequeueAfter: exclusionRetry}, false, nil
	case errors.As(err, &cell):
		// It is not shown on the attempt, whose message says why it is rolled back.
		res, err := r.setRecovery(ctx, m, m.Status.Epoch, AwaitingCell(m.Status.Epoch, cell))
		if err == nil && res.IsZero() {
			res.RequeueAfter = exclusionRetry
		}
		return res, false, err
	case errors.As(err, &back):
		// The rollback waits too: it is the host that says what became of the guest.
		res, err := r.setRecovery(ctx, m, m.Status.Epoch, back.condition(m))
		if err == nil && res.IsZero() {
			res.RequeueAfter = exclusionRetry
		}
		return res, false, err
	case err != nil:
		return ctrl.Result{}, false, err
	case f == nil:
		// The Machine moved on, or the cache is behind it.
		return ctrl.Result{RequeueAfter: staleRetry}, false, nil
	}
	return ctrl.Result{}, true, nil
}

// releaseLostTarget drops the broker's hold on the grants of m's target
// epoch being deleted, standing in for the cell that can no longer release
// them (as a Complete Fence stands in for a recovered epoch's): a rollback
// whose target's host or cell is Lost, and whose source reported no success
// for the endpoint it was handed, or was never handed one. The volumeprovider
// then unpublishes the target's MIGRATION_TARGET holder, which the backend
// tombstones. It needs no word of the lost host, as the target never got the right
// to write (VolumeRuntime.Unpublish). This is safe without a Fence of the target
// epoch, which would cut the Active source too (a Fence covers every epoch up to
// its own): the target never received the Machine and was never promoted, the
// source is Active, and the tombstone keeps the target's holder from ever coming
// back.
//
// The grant itself has to say so, as the apiserver has it now: it is a
// MigrationTarget's, and its provider never promoted it. Any other stays held, and
// the attempt waits: what was active on a lost host goes only under a Fence.
//
// The copies on the Lost host keep their computelet's finalizer until the Host is
// deleted, that of a network grant until its original here is gone too; the
// rollback does not wait for them.
func (r *Reconciler) releaseLostTarget(ctx context.Context, m *computev1alpha1.Machine, epoch int64) error {
	ofEpoch := client.MatchingLabels{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}
	var grants []client.Object
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	add := func(g client.Object, mode runtimev1alpha1.GrantMode, promoted int64) {
		if mode == runtimev1alpha1.GrantModeMigrationTarget && promoted == 0 {
			grants = append(grants, g)
			return
		}
		ctrl.LoggerFrom(ctx).Info("the grant of a lost migration target stays held: it was active", "grant", g.GetName(), "mode", mode, "promotedEpoch", promoted)
	}
	if err := r.APIReader.List(ctx, nets, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return fmt.Errorf("listing the network attachments of epoch %d: %w", epoch, err)
	}
	for i := range nets.Items {
		add(&nets.Items[i], nets.Items[i].Spec.Mode, nets.Items[i].Status.PromotedEpoch)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.APIReader.List(ctx, vols, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return fmt.Errorf("listing the volume attachments of epoch %d: %w", epoch, err)
	}
	for i := range vols.Items {
		add(&vols.Items[i], vols.Items[i].Spec.Mode, vols.Items[i].Status.PromotedEpoch)
	}
	for _, g := range grants {
		if err := r.dropBrokerHold(ctx, g); err != nil {
			return err
		}
	}
	return nil
}

// blockWhileRecovering says that no migration starts while m's epoch is being
// recovered, if one is asked for, and takes that back if none is any more. The
// recovery goes on in the same pass. An attempt from this epoch that rolled back
// keeps its RolledBack, which names the recovery: Blocked would replace it, and the
// advance would then clear Blocked, leaving no word of the attempt.
func (r *Reconciler) blockWhileRecovering(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	if Requested(m, inst) == nil {
		return ctrl.Result{}, r.clearWaiting(ctx, m)
	}
	if rolledBackAt(m, m.Status.Migration) {
		return ctrl.Result{}, nil
	}
	return r.setMigration(ctx, m, m.Status.Migration, ptr.To(MigrationBlocked(fmt.Sprintf("epoch %d is being recovered", m.Status.Epoch))))
}

// block reports m Blocked for why.
func (r *Reconciler) block(ctx context.Context, m *computev1alpha1.Machine, why string) (ctrl.Result, bool, error) {
	res, err := r.setMigration(ctx, m, m.Status.Migration, ptr.To(MigrationBlocked(why)))
	return res, true, err
}
