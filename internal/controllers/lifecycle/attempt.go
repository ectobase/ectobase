// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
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
	"github.com/ectobase/ectobase/internal/index"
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
	// DefaultMaxLiveVolumes is how many volumes a VM may have that moves live: the guest
	// stands still for each, about 2 s in all with this many.
	DefaultMaxLiveVolumes = 8
	// DefaultMigrationRetryDelay is how long a rolled-back attempt waits
	// before the next while its trigger persists.
	DefaultMigrationRetryDelay = 30 * time.Second

	// queuedRetry is how soon a Machine queued behind its host's drain
	// concurrency is looked at again: nothing else enqueues it when a slot
	// frees.
	queuedRetry = 2 * time.Second
	// asksFor is how long a Machine that asked for its turn in a drain counts as
	// asking. It asks again after queuedRetry, or later if there is much to do.
	asksFor = 15 * time.Second
)

// startAttempt starts an attempt to move m away from where inst, the instance of
// its epoch, is, in mode. A live one waits while no guest may leave its cell live, also
// where it could stay in the cell: its target would not be placed there either. One for a
// drain waits while enough others of the same cell are on their way, and lets those that
// ask too and looked for a place longer ago go first.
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
		wait, err := r.drainTurn(ctx, m, sourceCell)
		if err != nil {
			return ctrl.Result{}, err
		}
		if wait != nil {
			r.asksForTurn(m.UID, sourceCell)
			res, err := r.setMigration(ctx, m, st, wait)
			if err != nil || !res.IsZero() {
				return res, err
			}
			return ctrl.Result{RequeueAfter: queuedRetry}, nil
		}
	}
	if mode == computev1alpha1.MigrationModeLive && req.Mode == computev1alpha1.MigrationModeAuto &&
		ModeAllowed(inst, computev1alpha1.MigrationModeOffline) && r.aloneInGroup(ctx, inst) {
		mode = computev1alpha1.MigrationModeOffline
		offlineReason = fmt.Sprintf("no other host in migration group %q", inst.Status.HostMigrationGroup)
	}
	started := Start(m, req, mode, offlineReason, sourceCell, inst.Status.Host, metav1.Now().Rfc3339Copy())
	res, err := r.setMigration(ctx, m, started, ptr.To(MigrationProgress(started)))
	if err == nil && res.IsZero() && req.Trigger == computev1alpha1.MigrationTriggerDrain {
		r.assumeDrain(m.UID, sourceCell)
	}
	return res, err
}

// aloneInGroup checks the host lists of all cells once, when an Auto move
// gets its turn. A full host still counts. An incomplete report leaves
// the decision to placement.
// The reports can rule out a live attempt, never admit a target.
func (r *Reconciler) aloneInGroup(ctx context.Context, a *runtimev1alpha1.MachineInstance) bool {
	group := a.Status.HostMigrationGroup
	if group == "" || a.Spec.CellRef == nil || a.Status.Execution == nil || a.Status.Execution.HostRef == nil {
		return false
	}
	source := a.Status.Execution.HostRef
	cells := &computev1alpha1.ComputeCellList{}
	if err := r.APIReader.List(ctx, cells); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "cannot list cells, waiting for live placement", "group", group)
		return false
	}
	found := false
	for i := range cells.Items {
		c := &cells.Items[i]
		if computev1alpha1.RetiredAndEmpty(c) {
			continue
		}
		if !currentHostList(c) {
			return false
		}
		for _, h := range c.Status.Hosts {
			if h.MigrationGroup == nil || h.Generation == "" {
				return false
			}
			if c.Name == a.Spec.CellRef.Name && h.Name == source.Name {
				if c.UID != a.Spec.CellRef.UID || !listedAlive(a, c) || h.Name != a.Status.Host || *h.MigrationGroup != group {
					return false
				}
				found = true
			} else if *h.MigrationGroup == group {
				return false
			}
		}
	}
	return found
}

// currentHostList reports whether the cell still sends complete reports.
// The counts and the list come in one write.
func currentHostList(c *computev1alpha1.ComputeCell) bool {
	report := meta.FindStatusCondition(c.Status.Conditions, computev1alpha1.ConditionHealthReported)
	return report != nil && report.Status == metav1.ConditionTrue && report.ObservedGeneration == c.Generation &&
		SourceNotTrusted(c) == "" && c.Status.Health != nil && int(c.Status.Health.Hosts.Total) == len(c.Status.Hosts)
}

// cellName is the name of the cell inst is placed on, "" while it is not.
func cellName(inst *runtimev1alpha1.MachineInstance) string {
	if inst == nil || inst.Spec.CellRef == nil {
		return ""
	}
	return inst.Spec.CellRef.Name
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

// attempt is what the pass knows of m's attempt in progress, whose source is m's
// assignment source and whose source epoch's recovery trigger is trigger, and the
// instance that holds its place, nil while it is not there. What the two cells of a live
// one say is moveLive's to add.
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
	a := Attempt{
		Phase:            st.Phase,
		Mode:             st.Mode,
		Requested:        StillRequested(m, source, st.Trigger),
		SourceRecovery:   trigger,
		TargetLost:       lost,
		TargetAway:       away,
		TargetUnplaced:   TargetUnplaced(target),
		TargetNoFit:      TargetNoFit(target),
		Started:          st.StartTime.Time,
		Now:              r.now(),
		NoFitTimeout:     r.noFitTimeout(),
		PrepareTimeout:   r.prepareTimeout(),
		MigrationTimeout: r.migrationTimeout(),
	}
	if st.Unplaced != nil {
		a.UnplacedSince = st.Unplaced.Since.Time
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

// stopForPlace takes an offline attempt to where its source, which has a place to go
// to, has stopped, or had its time to; until then stopped is false.
func (r *Reconciler) stopForPlace(ctx context.Context, m *computev1alpha1.Machine, source *runtimev1alpha1.MachineInstance, trigger Ending) (stopped bool, res ctrl.Result, err error) {
	st := m.Status.Migration
	a, target, err := r.attempt(ctx, m, source, trigger)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	needsPlace := source.Status.State != runtimev1alpha1.InstanceStatePaused
	if cause, ok := RollbackCause(a); ok && (needsPlace || !cause.Unplaced) {
		cause.Cell = cellName(target)
		res, err := r.startRollback(ctx, m, trigger, cause)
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
	if !instance.GuestStopped(source) && !GaveBack(source) && !StopOverdue(source) {
		// The source's report enqueues m. So does taking back the request.
		res, err := r.moveMessage(ctx, m, StoppingMessage(m.Status.Migration))
		return false, res, err
	}
	return true, ctrl.Result{}, nil
}

// StopOverdue reports whether the host of the assignment a had its time to stop its VM, as a's
// cell says of a as it is now. For a move nobody waits any longer: from Revoking on, which
// central writes then, the move cannot be taken back, and the cell cuts the epoch off.
func StopOverdue(a *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionStopOverdue)
	return a.Spec.Power == runtimev1alpha1.PowerOff && c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == a.Generation
}

// placed reports whether target has a host.
func placed(target *runtimev1alpha1.MachineInstance) bool {
	return target != nil && target.Status.HostRef != nil
}

// switchedOver ends an attempt whose switchover advanced m to its target
// epoch, which inst realizes: Succeeded once inst runs as its power asks,
// or at once should the new epoch need recovery, which alone applies after
// the commit point (migration spec §3a, "Interplay with recovery"). A live one whose guest
// starts again from its volumes has failed, although the Machine stays where it moved to.
func (r *Reconciler) switchedOver(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, trigger Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	switch {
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
// it (liveAttempts, targetTimedOut) and recording a cell
// without a place in the same write, then goes on with the rollback (see
// finishRollback).
func (r *Reconciler) startRollback(ctx context.Context, m *computev1alpha1.Machine, trigger Ending, cause Cause) (ctrl.Result, error) {
	next := rollingBack(m.Status.Migration, cause)
	if res, err := r.setMigration(ctx, m, next, ptr.To(MigrationProgress(next))); err != nil || !res.IsZero() {
		return res, err
	}
	return r.finishRollback(ctx, m, trigger)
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
	return &next
}

// finishRollback drives m's offline attempt rolling back (migration spec §3.8), whose source
// epoch's recovery trigger is trigger ("" if none). Leaving Stopping gave the source its
// power back, and its target only held a place, which the instance controller deletes:
//  1. a recovery trigger ends the attempt at once: the recovery is not held back by the
//     target, and its advance skips the burned target epoch (NextEpoch)
//  2. otherwise it ends RolledBack once the apiserver shows nothing of the target epoch
func (r *Reconciler) finishRollback(ctx context.Context, m *computev1alpha1.Machine, trigger Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	if trigger != "" {
		return r.endMigration(ctx, m, MigrationRolledBack(st.Message))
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
// after the last attempt from that epoch ended; the zero time without one. One that got no
// target for as long as PrepareTimeout, and may not move offline either (offline), waits that
// long each time: only a host that is not there yet can help it, and each attempt takes a turn
// of the drain and a range of epochs.
func (r *Reconciler) retryAt(st *computev1alpha1.MachineMigrationStatus, epoch int64, offline bool) time.Time {
	if st == nil || st.EndTime == nil || st.SourceEpoch != epoch {
		return time.Time{}
	}
	if st.TargetTimedOut && !offline {
		return st.EndTime.Add(max(r.retryDelay(), r.prepareTimeout()))
	}
	return st.EndTime.Add(r.retryDelay())
}

// liveRefusal lists the grants of m's epoch from the cache and returns
// LiveRefusal's answer for m, inst and them.
func (r *Reconciler) liveRefusal(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (refusal string, wait time.Duration, err error) {
	ofMachine := index.MachineUID.Is(string(m.UID))
	ofEpoch := client.MatchingLabels{runtimev1alpha1.LabelEpoch: strconv.FormatInt(m.Status.Epoch, 10)}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(m.Namespace), ofMachine, ofEpoch); err != nil {
		return "", 0, fmt.Errorf("listing network attachments: %w", err)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(m.Namespace), ofMachine, ofEpoch); err != nil {
		return "", 0, fmt.Errorf("listing volume attachments: %w", err)
	}
	refusal, wait = LiveRefusal(inst, nets.Items, vols.Items, r.MaxLiveVolumes, r.now())
	return refusal, wait, nil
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

// handOff hands the target's endpoint to the source (migration spec §3.5),
// with the attempt's id ([af] §4.22.1): its spec.migration.targetEndpoint and
// attemptID, applied under MigrationFieldManager and guarded by its UID. The
// cell agent delivers them with the rest of the spec.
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

// drainTurn says what m, which is to leave a draining host of cell, waits for, nil if it
// is its turn. It counts the other Machines that leave one: those the cache shows (see
// DrainBusy), and those this controller started that the cache does not show yet (see
// pendingDrains). Between the count and assumeDrain nothing is locked: the limit holds
// because the controller has one worker (controllerOptions). With a turn free, the order
// decides (see lookedBefore).
func (r *Reconciler) drainTurn(ctx context.Context, m *computev1alpha1.Machine, cell string) (*metav1.Condition, error) {
	machines := &computev1alpha1.MachineList{}
	if err := r.List(ctx, machines, client.UnsafeDisableDeepCopy); err != nil { // only counted and compared
		return nil, fmt.Errorf("listing machines: %w", err)
	}
	busy, limit := DrainBusy(machines.Items, cell, m.UID), r.drainConcurrency()
	r.mu.Lock()
	defer r.mu.Unlock()
	busy += pendingDrains(r.drainStarts, machines.Items, cell, m.UID, r.now())
	if busy >= limit {
		return ptr.To(MigrationQueued(cell, busy, limit)), nil
	}
	if lookedBefore(r.drainAsks, machines.Items, cell, m, r.now()) {
		return ptr.To(MigrationNotNext(cell)), nil
	}
	return nil, nil
}

// asksForTurn records that the Machine uid waits for its turn to leave a draining host of
// cell, until the next pass over it (asksNoMore).
func (r *Reconciler) asksForTurn(uid types.UID, cell string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drainAsks == nil {
		r.drainAsks = map[types.UID]drainStart{}
	}
	r.drainAsks[uid] = drainStart{cell: cell, at: r.now()}
}

func (r *Reconciler) asksNoMore(uid types.UID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.drainAsks, uid)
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
