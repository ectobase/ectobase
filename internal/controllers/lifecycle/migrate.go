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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

const (
	// DefaultMigrationPrepareTimeout is how long a target may take to get its
	// place, and a live one to report its endpoint too, unless configured otherwise
	// (--migration-prepare-timeout).
	DefaultMigrationPrepareTimeout = 5 * time.Minute
	// DefaultMigrationNoFitTimeout is how long an attempt waits for room once
	// a scheduler said that nothing takes its target: short, as it holds a slot
	// of its host's drain, and it is tried again.
	DefaultMigrationNoFitTimeout = 30 * time.Second
	// DefaultMigrationTimeout is how long a live attempt may take, unless
	// configured otherwise (--migration-timeout).
	DefaultMigrationTimeout = 30 * time.Minute
	// DefaultDrainConcurrency is how many Machines of one cell leave a draining
	// host at once, unless configured otherwise (--drain-concurrency).
	DefaultDrainConcurrency = 1
	// DefaultMigrationRetryDelay is how long a rolled-back attempt waits
	// before the next while its trigger persists.
	DefaultMigrationRetryDelay = 30 * time.Second

	// queuedRetry is how soon a Machine queued behind its host's drain
	// concurrency is looked at again: nothing else enqueues it when a slot
	// frees.
	queuedRetry = 2 * time.Second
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

// startAttempt starts an attempt to move m away from where inst, the instance of
// its epoch, is, in mode. A live one waits while no guest may leave its cell live, also
// where it could stay in the cell: its target would not be placed there either. One for a
// drain waits while enough others of the same cell are on their way.
func (r *Reconciler) startAttempt(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, req Request, mode computev1alpha1.MigrationMode, offlineReason string) (ctrl.Result, error) {
	st, sourceCell := m.Status.Migration, cellName(inst)
	if mode == computev1alpha1.MigrationModeLive {
		cell, err := r.cellOf(ctx, inst)
		if err != nil {
			return ctrl.Result{}, err
		}
		if why := SourceNotTrusted(cell); why != "" {
			return r.setMigration(ctx, m, st, ptr.To(MigrationHeld(why))) // the cell enqueues m
		}
	}
	if req.Trigger == computev1alpha1.MigrationTriggerDrain {
		busy, err := r.drainBusy(ctx, sourceCell, m.UID)
		if err != nil {
			return ctrl.Result{}, err
		}
		if limit := r.drainConcurrency(); busy >= limit {
			res, err := r.setMigration(ctx, m, st, ptr.To(MigrationQueued(sourceCell, busy, limit)))
			if err != nil || !res.IsZero() {
				return res, err
			}
			return ctrl.Result{RequeueAfter: queuedRetry}, nil
		}
	}
	started := Start(m, req, mode, offlineReason, sourceCell, inst.Status.Host, metav1.Now().Rfc3339Copy())
	res, err := r.setMigration(ctx, m, started, ptr.To(MigrationProgress(started)))
	if err == nil && res.IsZero() && req.Trigger == computev1alpha1.MigrationTriggerDrain {
		r.assumeDrain(m.UID, sourceCell)
	}
	return res, err
}

// cellName is the name of the cell inst is placed on, "" while it is not.
func cellName(inst *runtimev1alpha1.MachineInstance) string {
	if inst == nil || inst.Spec.CellRef == nil {
		return ""
	}
	return inst.Spec.CellRef.Name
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

// heldBeforeHandOff reports whether the live attempt of m from source to target, which is
// prepared, waits with the order to send the guest, and says so on m: the guest would leave
// its cell, and none may now (see SourceNotTrusted). That was so when the attempt started,
// but the cell may have been cut off since, and would carry the order out as soon as it is
// back. The attempt's own time limit ends the wait.
func (r *Reconciler) heldBeforeHandOff(ctx context.Context, m *computev1alpha1.Machine, source, target *runtimev1alpha1.MachineInstance) (bool, ctrl.Result, error) {
	if cellName(source) == cellName(target) {
		return false, ctrl.Result{}, nil
	}
	cell, err := r.cellOf(ctx, source)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	why := SourceNotTrusted(cell)
	if why == "" {
		return false, ctrl.Result{}, nil
	}
	c := MigrationProgress(m.Status.Migration)
	c.Message += "; the target is ready, but the guest waits: " + why
	res, err := r.setMigration(ctx, m, m.Status.Migration, &c)
	return true, res, err
}

// attempt is what the pass knows of m's attempt in progress, whose source is
// source (nil if none) and whose source epoch's recovery trigger is trigger, and
// its target, nil while it is not there.
func (r *Reconciler) attempt(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending) (Attempt, *runtimev1alpha1.MachineInstance, error) {
	st := m.Status.Migration
	target, err := r.currentInstance(ctx, m, st.TargetEpoch)
	if err != nil {
		return Attempt{}, nil, err
	}
	lost, err := r.targetLost(ctx, target)
	if err != nil {
		return Attempt{}, nil, err
	}
	away := ""
	if st.Mode == computev1alpha1.MigrationModeOffline {
		c, err := r.cellOf(ctx, target)
		if err != nil {
			return Attempt{}, nil, err
		}
		away = TargetAway(c)
	}
	missing, err := r.missingCell(ctx, st.TargetCell)
	if err != nil {
		return Attempt{}, nil, err
	}
	a := Attempt{
		Phase:            st.Phase,
		Mode:             st.Mode,
		Requested:        StillRequested(m, source, st.Trigger),
		SourceGone:       source == nil,
		SourceRecovery:   trigger,
		MissingCell:      missing,
		TargetLost:       lost,
		TargetAway:       away,
		TargetRefused:    TargetRefusal(target),
		TargetUnplaced:   TargetUnplaced(target),
		TargetNoFit:      TargetNoFit(target),
		Endpoint:         Endpoint(target),
		AttemptID:        st.AttemptID,
		Started:          st.StartTime.Time,
		Now:              r.now(),
		NoFitTimeout:     r.noFitTimeout(),
		PrepareTimeout:   r.prepareTimeout(),
		MigrationTimeout: r.migrationTimeout(),
	}
	if st.Unplaced != nil {
		a.UnplacedSince = st.Unplaced.Since.Time
	}
	if source != nil {
		a.Source = source.Status.Migration
		if source.Spec.Migration != nil {
			a.HandedOff = source.Spec.Migration.TargetEndpoint
		}
	}
	if st.HandedOff != "" {
		// What was handed off, as recorded before the source was handed it:
		// the cache may not show the hand-off yet.
		a.HandedOff = st.HandedOff
	}
	return a, target, nil
}

// handOffAgain hands source the endpoint m's Migrating attempt recorded,
// should the hand-off not have landed. The pass may have written nothing, so
// no resourceVersion guards the apply: a Machine the cache still shows
// Migrating may be rolling back, and while the source's cache lags too, the
// apply would take back the rollback's withdrawn. So the Machine is read past
// the cache first, and the endpoint is handed only while the apiserver shows
// this attempt Migrating with it; otherwise the pass looks again shortly.
func (r *Reconciler) handOffAgain(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, endpoint, attemptID, cell string) (ctrl.Result, error) {
	if handedOver(source, endpoint, attemptID) {
		return ctrl.Result{}, nil
	}
	got, err := r.machinePastCache(ctx, m)
	if err != nil || got == nil {
		return ctrl.Result{}, err
	}
	if now := got.Status.Migration; now == nil || now.Phase != computev1alpha1.MigrationPhaseMigrating ||
		now.TargetEpoch != m.Status.Migration.TargetEpoch || now.HandedOff != endpoint || now.AttemptID != attemptID {
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	}
	return ctrl.Result{}, r.handOff(ctx, source, endpoint, attemptID, cell)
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

// machinePastCache reads m as the apiserver shows it: nil once it is gone
// or replaced.
func (r *Reconciler) machinePastCache(ctx context.Context, m *computev1alpha1.Machine) (*computev1alpha1.Machine, error) {
	got := &computev1alpha1.Machine{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(m), got); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading %s past the cache: %w", m.Name, err)
	}
	if got.UID != m.UID {
		return nil, nil
	}
	return got, nil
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

// stopForPlace takes an offline attempt to where its source, which has a place to go
// to, has stopped; until then stopped is false.
func (r *Reconciler) stopForPlace(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending) (stopped bool, res ctrl.Result, err error) {
	st := m.Status.Migration
	a, target, err := r.attempt(ctx, m, source, trigger)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	needsPlace := source.Status.State != runtimev1alpha1.InstanceStatePaused
	if cause, ok := RollbackCause(a); ok && (needsPlace || !cause.Unplaced) {
		cause.Cell = cellName(target)
		res, err := r.startRollback(ctx, m, source, trigger, cause)
		return false, res, err
	}
	if st.Phase == computev1alpha1.MigrationPhasePreparing {
		if !placed(target) && (needsPlace || a.TargetNoFit == "") {
			if res, err := r.setMigration(ctx, m, st, ptr.To(MigrationWaiting(st, target))); err != nil || !res.IsZero() {
				return false, res, err
			}
			return false, ctrl.Result{RequeueAfter: max(a.Deadline().Sub(a.Now), time.Second)}, nil
		}
		next := *st
		next.Phase = computev1alpha1.MigrationPhaseStopping
		if res, err := r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next))); err != nil || !res.IsZero() {
			return false, res, err
		}
	}
	if !instance.GuestStopped(source) && !GaveBack(source) {
		// The source's report enqueues m. So does taking back the request.
		res, err := r.moveMessage(ctx, m, StoppingMessage(m.Status.Migration))
		return false, res, err
	}
	return true, ctrl.Result{}, nil
}

// placed reports whether target has a host.
func placed(target *runtimev1alpha1.MachineInstance) bool {
	return target != nil && target.Status.HostRef != nil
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

// switchedOver ends an attempt whose switchover advanced m to its target
// epoch, which inst realizes: Succeeded once inst runs as its power asks,
// or at once should the new epoch need recovery, which alone applies after
// the commit point (migration spec §3a, "Interplay with recovery"). A live one whose guest
// starts again from its volumes has failed, although the Machine stays where it moved to.
func (r *Reconciler) switchedOver(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, trigger Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	switch {
	case trigger == EndingMemoryDropped:
		return r.endMigration(ctx, m, MigrationRolledBack(NotLiveMessage(st.SourceHost, inst.Status.Host)))
	case trigger != "":
		return r.endMigration(ctx, m, MigrationSucceeded(st, m.Status.Epoch, trigger))
	case GaveBack(inst):
		return r.endMigration(ctx, m, MigrationSucceeded(st, m.Status.Epoch, Ending(runtimev1alpha1.ExecutionNoRoom)))
	case Reached(inst) && cellSaid(inst, runtimev1alpha1.ReasonMemoryDropped) != nil:
		return r.endMigration(ctx, m, MigrationRolledBack(NotLiveMessage(st.SourceHost, "")))
	case Reached(inst):
		return r.endMigration(ctx, m, MigrationSucceeded(st, m.Status.Epoch, ""))
	}
	return r.setMigration(ctx, m, st, ptr.To(MigrationProgress(st)))
}

// startRollback moves m's attempt to RollingBack for cause, counting
// it (liveAttempts, targetTimedOut) and recording a lost target, or a cell
// without a place, in the same write, then goes on with the rollback (see
// finishRollback).
func (r *Reconciler) startRollback(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending, cause Cause) (ctrl.Result, error) {
	next := rollingBack(m.Status.Migration, cause)
	if res, err := r.setMigration(ctx, m, next, ptr.To(MigrationProgress(next))); err != nil || !res.IsZero() {
		return res, err
	}
	return r.finishRollback(ctx, m, source, trigger)
}

// rollingBack is st rolling back for cause.
func rollingBack(st *computev1alpha1.MachineMigrationStatus, cause Cause) *computev1alpha1.MachineMigrationStatus {
	next := *st
	next.Phase, next.Message = computev1alpha1.MigrationPhaseRollingBack, cause.Message
	if next.OfflineReason != "" {
		// The rollback's message, which RolledBack carries on, keeps why the
		// attempt went offline.
		next.Message += fmt.Sprintf(" (offline, %s)", next.OfflineReason)
	}
	if cause.MigrateFailed {
		next.LiveAttempts++
	}
	if cause.TargetTimedOut {
		next.TargetTimedOut = true
	}
	if cause.Unplaced {
		next.Unplaced = Unplaced(&next, cause.Cell)
	}
	if cause.TargetLost {
		next.TargetLost = true
	}
	return &next
}

// finishRollback drives m's attempt rolling back (migration spec §3.8), whose
// source is source (nil if gone) and whose source epoch's recovery trigger is
// trigger ("" if none):
//  1. after the hand-off, while the source's outcome for the endpoint it was
//     handed is not known, the target is kept (see awaitOutcome): the
//     transfer may have succeeded, and the attempt then rolls forward
//  2. it takes the target endpoint back from the source, so its computelet
//     cancels a migration in flight
//  3. a recovery trigger of the source epoch ends the attempt at once: the
//     recovery is not held back by the target's release, and its advance
//     skips the burned target epoch (NextEpoch). After the hand-off it
//     fences the epoch first, the kept target with it, or, where the
//     recovery waits for the operator, keeps waiting (see awaitOutcome)
//  4. a target seen Lost has the broker's hold on its grants dropped in its
//     cell's place (see releaseLostTarget)
//  5. once the apiserver shows nothing of the target epoch, the attempt ends
//     RolledBack: the instance controller deletes the target, and its
//     release runs Delete, Detach and Unpublish, whose tombstones stop a
//     zombie target
//
// An offline attempt's target only held its place; leaving Stopping gave the source
// its power back.
func (r *Reconciler) finishRollback(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	if st.Mode == computev1alpha1.MigrationModeLive && st.HandedOff != "" {
		return r.awaitOutcome(ctx, m, source, trigger)
	}
	if source != nil {
		if err := r.withdraw(ctx, source, "", ""); err != nil {
			return ctrl.Result{}, err
		}
	}
	if trigger != "" {
		return r.endMigration(ctx, m, MigrationRolledBack(st.Message))
	}
	if st.TargetLost {
		if err := r.releaseLostTarget(ctx, m, st.TargetEpoch); err != nil {
			return ctrl.Result{}, err
		}
	}
	left, err := r.epochLeft(ctx, m, st.TargetEpoch)
	if err != nil {
		return ctrl.Result{}, err
	}
	if left {
		// The deletions' events enqueue m; the apiserver may be ahead of them.
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	}
	return r.endMigration(ctx, m, MigrationRolledBack(st.Message))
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

// endMigration ends m's attempt with the Migration condition c, keeping what
// later attempts need (see End).
func (r *Reconciler) endMigration(ctx context.Context, m *computev1alpha1.Machine, c metav1.Condition) (ctrl.Result, error) {
	res, err := r.setMigration(ctx, m, End(m.Status.Migration, metav1.Now().Rfc3339Copy()), &c)
	if err == nil && res.IsZero() {
		r.forgetDrain(m.UID)
	}
	return res, err
}

// advanceTo commits a switchover: status.epoch becomes epoch, under
// FieldManager, guarded by the resourceVersion read (migration spec §3.7.2,
// §3a.4), the Recovery condition carried as it is (see EpochStatus).
func (r *Reconciler) advanceTo(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (ctrl.Result, error) {
	if err := r.Status().Apply(ctx, EpochStatus(m, epoch), client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || applyutil.IsGone(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("advancing %s to epoch %d: %w", m.Name, epoch, err)
	}
	return ctrl.Result{}, nil
}

// setMigration writes the status MigrationFieldManager owns (see
// MigrationStatus): st and the Migration condition c (nil: none). It
// records on m what it wrote, its resourceVersion included, so a later write
// of the same pass is guarded by it. A Machine changed or gone since it was
// read is looked at again shortly.
func (r *Reconciler) setMigration(ctx context.Context, m *computev1alpha1.Machine, st *computev1alpha1.MachineMigrationStatus, c *metav1.Condition) (ctrl.Result, error) {
	now := metav1.Now()
	obj := MigrationStatus(m, st, c, now)
	if obj == nil {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(MigrationFieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || applyutil.IsGone(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("writing the migration status of %s: %w", m.Name, err)
	}
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	prev := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration)
	m.Status.Migration = st.DeepCopy()
	if c != nil {
		meta.SetStatusCondition(&m.Status.Conditions, stampMigration(m, *c, prev, now))
	} else {
		meta.RemoveStatusCondition(&m.Status.Conditions, computev1alpha1.ConditionMigration)
	}
	return ctrl.Result{}, nil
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

// clearWaiting takes a Blocked or Queued Migration condition back, and what
// attempts without a place left (status.migration.unplaced), once
// nothing asks for a migration.
func (r *Reconciler) clearWaiting(ctx context.Context, m *computev1alpha1.Machine) error {
	c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration)
	st := m.Status.Migration
	if c != nil && (c.Reason == computev1alpha1.ReasonBlocked || c.Reason == computev1alpha1.ReasonQueued) {
		c = nil
	} else if st == nil || st.Unplaced == nil {
		return nil
	}
	if st != nil {
		st = st.DeepCopy()
		st.Unplaced = nil
	}
	_, err := r.setMigration(ctx, m, st, c)
	return err
}

// rolledBackAt reports whether m's Migration condition is RolledBack for an
// attempt st ended from m's current epoch.
func rolledBackAt(m *computev1alpha1.Machine, st *computev1alpha1.MachineMigrationStatus) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration)
	return c != nil && c.Reason == computev1alpha1.ReasonRolledBack && st != nil && st.SourceEpoch == m.Status.Epoch
}

// recovering reports whether m reports a recovery that has not finished:
// Recovery present and not True.
func recovering(m *computev1alpha1.Machine) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
	return c != nil && c.Status != metav1.ConditionTrue
}

// retryAt is when the next attempt of a Machine at epoch may start: RetryDelay
// after the last attempt from that epoch ended; the zero time without one.
func (r *Reconciler) retryAt(st *computev1alpha1.MachineMigrationStatus, epoch int64) time.Time {
	if st == nil || st.EndTime == nil || st.SourceEpoch != epoch {
		return time.Time{}
	}
	return st.EndTime.Add(r.retryDelay())
}

// liveRefusal lists the grants of m's epoch from the cache and returns
// LiveRefusal's answer for m, inst and them.
func (r *Reconciler) liveRefusal(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (string, error) {
	ofEpoch := client.MatchingLabels{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(m.Status.Epoch, 10),
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return "", fmt.Errorf("listing network attachments: %w", err)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return "", fmt.Errorf("listing volume attachments: %w", err)
	}
	return LiveRefusal(m, inst, nets.Items, vols.Items), nil
}

// targetLost returns why the live target is lost (see TargetLost), reading
// its ComputeCell from the cache, or "".
func (r *Reconciler) targetLost(ctx context.Context, target *runtimev1alpha1.MachineInstance) (string, error) {
	if target == nil {
		return "", nil
	}
	c, err := r.cellOf(ctx, target)
	if err != nil {
		return "", err
	}
	return TargetLost(target, c), nil
}

// missingCell returns name when it names no ComputeCell, as the apiserver
// shows it, and "" otherwise.
func (r *Reconciler) missingCell(ctx context.Context, name string) (string, error) {
	if name == "" {
		return "", nil
	}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: name}, &computev1alpha1.ComputeCell{}); err != nil {
		if apierrors.IsNotFound(err) {
			return name, nil
		}
		return "", err
	}
	return "", nil
}

// handOff hands the target's endpoint to the source (migration spec §3.5),
// with the attempt's id ([af] §4.22.1): its spec.migration.targetEndpoint and
// attemptID, applied under MigrationFieldManager and guarded by its UID. The
// broker delivers them with the rest of the spec.
func (r *Reconciler) handOff(ctx context.Context, source *runtimev1alpha1.MachineInstance, endpoint, attemptID, cell string) error {
	if handedOver(source, endpoint, attemptID) {
		return nil
	}
	order := runtimeac.InstanceMigration().WithTargetEndpoint(endpoint).WithAttemptID(attemptID)
	if cell != "" {
		order.WithTargetCell(cell)
	}
	obj := runtimeac.MachineInstance(source.Name, source.Namespace).WithUID(source.UID).WithSpec(runtimeac.MachineInstanceSpec().WithMigration(order))
	if err := r.Apply(ctx, obj, client.FieldOwner(MigrationFieldManager), client.ForceOwnership); err != nil && !applyutil.IsGone(err) {
		return fmt.Errorf("handing %s the target's endpoint: %w", source.Name, err)
	}
	return nil
}

// handedOver reports whether source shows the hand-off of endpoint as
// attemptID, withdrawn or not.
func handedOver(source *runtimev1alpha1.MachineInstance, endpoint, attemptID string) bool {
	mig := source.Spec.Migration
	return mig != nil && mig.TargetEndpoint == endpoint && mig.AttemptID == attemptID
}

// withdraw takes the target's endpoint back from the source, under
// MigrationFieldManager, guarded by its UID. With handedOff, the endpoint the
// source was handed as attemptID, it applies spec.migration{targetEndpoint:
// handedOff, attemptID, withdrawn: true}: the source must not start a
// migration to it, and answers for the attempt with what CancelMigration of
// it returns (migration spec §3.8, [af] §4.22.1). It applies on every
// pass, since the cache may not show the hand-off; an unchanged apply is a
// no-op. Without one (no hand-off, or its answer is known), it clears what
// the source shows by an apply of nothing, which removes the fields the
// manager owned.
func (r *Reconciler) withdraw(ctx context.Context, source *runtimev1alpha1.MachineInstance, handedOff, attemptID string) error {
	spec := runtimeac.MachineInstanceSpec()
	if handedOff != "" {
		order := runtimeac.InstanceMigration().WithTargetEndpoint(handedOff).WithAttemptID(attemptID).WithWithdrawn(true)
		if was := source.Spec.Migration; was != nil && was.TargetCell != "" {
			order.WithTargetCell(was.TargetCell)
		}
		spec.WithMigration(order)
	} else if source.Spec.Migration == nil || (source.Spec.Migration.TargetEndpoint == "" && !source.Spec.Migration.Withdrawn) {
		return nil
	}
	obj := runtimeac.MachineInstance(source.Name, source.Namespace).WithUID(source.UID).WithSpec(spec)
	if err := r.Apply(ctx, obj, client.FieldOwner(MigrationFieldManager), client.ForceOwnership); err != nil && !applyutil.IsGone(err) {
		return fmt.Errorf("taking the target's endpoint back from %s: %w", source.Name, err)
	}
	return nil
}

// epochLeft reports whether the apiserver shows an instance or a grant of
// m's epoch.
func (r *Reconciler) epochLeft(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (bool, error) {
	ofEpoch := client.MatchingLabels{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}
	for _, list := range []client.ObjectList{
		&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{},
	} {
		if err := r.APIReader.List(ctx, list, client.InNamespace(m.Namespace), ofEpoch); err != nil {
			return false, fmt.Errorf("listing what is left of epoch %d: %w", epoch, err)
		}
		if meta.LenList(list) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// drainBusy counts the Machines other than self that leave a draining host of
// cell: those the cache shows (see DrainBusy), and those this
// controller started that the cache does not show yet (see pendingDrains). Between
// the count and assumeDrain nothing is locked: the limit holds because the controller
// has one worker (controllerOptions).
func (r *Reconciler) drainBusy(ctx context.Context, cell string, self types.UID) (int, error) {
	machines := &computev1alpha1.MachineList{}
	if err := r.List(ctx, machines); err != nil {
		return 0, fmt.Errorf("listing machines: %w", err)
	}
	busy := DrainBusy(machines.Items, cell, self)
	r.mu.Lock()
	defer r.mu.Unlock()
	return busy + pendingDrains(r.drainStarts, machines.Items, cell, self, r.now()), nil
}

// assumeDrain records the drain attempt this controller started on the
// Machine uid from a host of cell, until the cache shows it (see pendingDrains).
func (r *Reconciler) assumeDrain(uid types.UID, cell string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drainStarts == nil {
		r.drainStarts = map[types.UID]drainStart{}
	}
	r.drainStarts[uid] = drainStart{cell: cell, at: r.now()}
}

func (r *Reconciler) forgetDrain(uid types.UID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.drainStarts, uid)
}

// noFitTimeout is never longer than the prepare timeout, which ends the wait
// in any case.
func (r *Reconciler) noFitTimeout() time.Duration {
	return min(cmpOr(r.NoFitTimeout, DefaultMigrationNoFitTimeout), r.prepareTimeout())
}

func (r *Reconciler) prepareTimeout() time.Duration {
	return cmpOr(r.PrepareTimeout, DefaultMigrationPrepareTimeout)
}

func (r *Reconciler) migrationTimeout() time.Duration {
	return cmpOr(r.MigrationTimeout, DefaultMigrationTimeout)
}

func (r *Reconciler) retryDelay() time.Duration {
	return cmpOr(r.RetryDelay, DefaultMigrationRetryDelay)
}

func (r *Reconciler) drainConcurrency() int {
	if r.DrainConcurrency > 0 {
		return r.DrainConcurrency
	}
	return DefaultDrainConcurrency
}

// cmpOr is d when it is positive, def otherwise.
func cmpOr(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}
