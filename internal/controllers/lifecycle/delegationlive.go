// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// A live migration of a delegated Machine between cells (models/tla, Handover). Central
// finds the place, has the range of the other cell prepared, and orders the cell that has
// the Machine to send the guest. From then on it is not needed: that cell gives the
// Machine up, and the other one has it once a backend promoted it there. Central follows
// what the two report.
//
// It decides only what they cannot settle: the cell that had the Machine will not run it
// again, and the other one has no guest to go on with, or one of the two is lost. Central
// then ends both ranges with one Fence at the backend of the first disk, unless the
// other cell took over before: the backend refuses it then, and the Machine is that cell's.

// handoverOf is what a's cell says of its part in attempt, nil if nothing.
func handoverOf(a *runtimev1alpha1.MachineInstance, attempt string) *runtimev1alpha1.ExecutionHandover {
	if a == nil || a.Status.Execution == nil || a.Status.Execution.Handover == nil || a.Status.Execution.Handover.AttemptID != attempt {
		return nil
	}
	return a.Status.Execution.Handover
}

func handover(a *runtimev1alpha1.MachineInstance, attempt string) runtimev1alpha1.HandoverState {
	if h := handoverOf(a, attempt); h != nil {
		return h.State
	}
	return ""
}

// tookOver reports whether p's cell has the Machine by its own word, in the attempt st.
// The word counts only once the order to send the guest is on record (handedOff), which is
// so before anybody gives it, or once central follows p anyway (SwitchingOver). Before the
// order, and after the guest stayed, the Machine runs in the cell that had it, and the
// word is false: it changes nothing, and the attempt ends as it would without it.
func tookOver(st *computev1alpha1.MachineMigrationStatus, p *runtimev1alpha1.MachineInstance) bool {
	return computev1alpha1.MigrationActive(st) && (st.HandedOff != "" || st.Phase == computev1alpha1.MigrationPhaseSwitchingOver) &&
		handover(p, st.AttemptID) == runtimev1alpha1.HandoverTookOver
}

// LeftItsCell reports whether a's cell gave the Machine away for good.
func LeftItsCell(a *runtimev1alpha1.MachineInstance) bool {
	if a.Status.Execution == nil || a.Status.Execution.Handover == nil {
		return false
	}
	s := a.Status.Execution.Handover.State
	return s == runtimev1alpha1.HandoverLeft || s == runtimev1alpha1.HandoverLost
}

// GaveBack reports whether a's cell gave the Machine back, as it has no room for it: it
// does not start it any more, and nothing of it runs there.
func GaveBack(a *runtimev1alpha1.MachineInstance) bool {
	given, _ := instance.GaveBack(a)
	return given
}

// delegatedLiveRefusal is why the delegated Machine m, whose assignment is a, does not
// migrate live to another cell, "" if it may, after wait at most (LiveRefusal).
func (r *Reconciler) delegatedLiveRefusal(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (refusal string, wait time.Duration, err error) {
	if m.Spec.EvictionStrategy == computev1alpha1.EvictionStrategyExternal {
		return "a Machine with evictionStrategy External is not moved live", 0, nil
	}
	if len(instance.RecordOf(a)) == 0 {
		return "the Machine has no volume and no interface, by whose backend it would change hands", 0, nil
	}
	if _, err := runtimev1alpha1.DelegatedRangeEnd(NextEpoch(m)+1, runtimev1alpha1.MaxDelegatedMachineEpoch); err != nil {
		return "there are not enough epochs left: " + err.Error(), 0, nil
	}
	grants, err := r.records().BaseGrants(ctx, a)
	if err != nil {
		return "", 0, err
	}
	if g := stuckGrant(grants, time.Now()); g != nil {
		return fmt.Sprintf("the Machine gave up %s, and its host has not let go of it: only a new start frees that", g.GetName()), 0, nil
	}
	return r.liveRefusal(ctx, m, a)
}

// DetachTime is within what a host lets go of a volume or an interface that a VM gave up.
const DetachTime = 10 * time.Second

// stuckGrant is one of an assignment's base grants that its Machine gave up more than
// DetachTime before now, and that is still there; nil if there is none. A live move carries
// only what both cells know the Machine to have, so it would wait for that one in vain.
func stuckGrant(grants []client.Object, now time.Time) client.Object {
	for _, g := range grants {
		if at := g.GetDeletionTimestamp(); !at.IsZero() && now.Sub(at.Time) > DetachTime {
			return g
		}
	}
	return nil
}

// moveLive drives the live attempt of the delegated Machine m, whose assignment is a.
// recovery is why its epoch must end otherwise, "" for nothing.
func (r *Reconciler) moveLive(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, recovery Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	p, err := r.assignmentOf(ctx, m, instance.PreparedEpoch(m))
	if err != nil {
		return ctrl.Result{}, err
	}
	if tookOver(st, p) {
		return r.handedTo(ctx, m, p, "")
	}
	at, target, err := r.attempt(ctx, m, a, recovery)
	if err != nil {
		return ctrl.Result{}, err
	}
	if at.TargetLost == "" {
		if at.TargetLost, err = r.targetLost(ctx, p); err != nil {
			return ctrl.Result{}, err
		}
	}
	if at.TargetLost == "" && p != nil && !p.DeletionTimestamp.IsZero() {
		at.TargetLost = "the assignment prepared for the target's cell was deleted"
	}
	// The cells do not report a migration of their own to central.
	at.Source, at.Endpoint, at.TargetRefused = nil, "", ""
	switch h := handoverOf(p, st.AttemptID); {
	case h == nil:
	case h.State == runtimev1alpha1.HandoverReceiving:
		at.Endpoint = h.Endpoint
	case h.State == runtimev1alpha1.HandoverNoGuest:
		at.TargetRefused = "the target has no guest to go on with: " + h.Message
	}
	if st.HandedOff != "" {
		return r.followHandOff(ctx, m, a, p, at, recovery)
	}
	if st.Phase == computev1alpha1.MigrationPhaseRollingBack {
		return r.undoLive(ctx, m, a, recovery)
	}
	if at.TargetAway == "" {
		in := target
		if p != nil {
			in = p
		}
		c, err := r.cellOf(ctx, in)
		if err != nil {
			return ctrl.Result{}, err
		}
		at.TargetAway = TargetAway(c)
	}
	cause, ok := RollbackCause(at)
	if GaveBack(a) {
		cause, ok = Cause{Message: "there is no guest to move: its cell had no room to start the Machine, and gave it back"}, true
	}
	if ok {
		cause.Cell = cellName(target)
		return r.giveUpLive(ctx, m, a, recovery, cause)
	}
	if at.Endpoint == "" {
		if res, err := r.setMigration(ctx, m, st, ptr.To(MigrationProgress(st))); err != nil || !res.IsZero() {
			return res, err
		}
		return ctrl.Result{RequeueAfter: max(at.Deadline().Sub(at.Now), time.Second)}, nil
	}
	if held, res, err := r.heldBeforeHandOff(ctx, m, a, p); held || err != nil {
		return cmp.Or(res, ctrl.Result{RequeueAfter: max(at.Deadline().Sub(at.Now), time.Second)}), err
	}
	// As in any live migration the endpoint is recorded before the order is given.
	next := *st
	next.Phase, next.HandedOff = computev1alpha1.MigrationPhaseMigrating, at.Endpoint
	if res, err := r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next))); err != nil || !res.IsZero() {
		return res, err
	}
	return ctrl.Result{RequeueAfter: max(at.Deadline().Sub(at.Now), time.Second)}, r.handOff(ctx, a, next.HandedOff, next.AttemptID, cellName(p))
}

// followHandOff goes on after a's cell may have been ordered to send the guest: only what
// that cell says, or central's decision, ends the attempt.
func (r *Reconciler) followHandOff(ctx context.Context, m *computev1alpha1.Machine, a, p *runtimev1alpha1.MachineInstance, at Attempt, recovery Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	if h := handoverOf(a, st.AttemptID); h != nil && h.State == runtimev1alpha1.HandoverStayed {
		next := *st
		next.HandedOff = ""
		if st.Phase != computev1alpha1.MigrationPhaseRollingBack {
			next.Phase, next.Message = computev1alpha1.MigrationPhaseRollingBack, "the guest stayed: "+h.Message
			next.LiveAttempts++
		}
		if res, err := r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next))); err != nil || !res.IsZero() {
			return res, err
		}
		return r.undoLive(ctx, m, a, recovery)
	}
	if why := undecided(a, st.AttemptID, at, recovery); why != "" {
		return r.decide(ctx, m, a, p, why, decisionReason(a, at, recovery))
	}
	if st.Phase != computev1alpha1.MigrationPhaseRollingBack {
		if cause, ok := RollbackCause(at); ok && !LeftItsCell(a) {
			return r.giveUpLive(ctx, m, a, recovery, cause)
		}
		if res, err := r.setMigration(ctx, m, st, ptr.To(MigrationProgress(st))); err != nil || !res.IsZero() {
			return res, err
		}
		if res, err := r.handOffAgain(ctx, m, a, st.HandedOff, st.AttemptID, cellName(p)); err != nil || !res.IsZero() {
			return res, err
		}
		return ctrl.Result{RequeueAfter: max(at.Deadline().Sub(at.Now), time.Second)}, nil
	}
	if err := r.withdraw(ctx, a, st.HandedOff, st.AttemptID); err != nil {
		return ctrl.Result{}, err
	}
	c := MigrationProgress(st)
	c.Message += fmt.Sprintf("; waiting for the word of cell %s or %s, whether the guest left", cellName(a), cellName(p))
	return r.setMigration(ctx, m, st, &c)
}

// undecided is why central has to say who has the Machine, "" if the cells will. It needs
// both: the cell that had it does not go on, and there is a reason to think that the other
// one does not either. Nothing here is a matter of time.
func undecided(a *runtimev1alpha1.MachineInstance, attempt string, at Attempt, recovery Ending) string {
	switch state := handover(a, attempt); {
	case recovery != "":
		return fmt.Sprintf("the epoch is being recovered (%s)", recovery)
	case state == runtimev1alpha1.HandoverLost:
		return "the guest was lost on its way: " + handoverOf(a, attempt).Message
	case state == runtimev1alpha1.HandoverLeft && at.TargetLost != "":
		return at.TargetLost
	case state == runtimev1alpha1.HandoverLeft && at.TargetRefused != "":
		return at.TargetRefused
	}
	return ""
}

// decisionReason is the reason of the Fence of decide: the recovery's, or the loss of the
// source's or the target's host. With both alive only the epoch is cut off.
func decisionReason(a *runtimev1alpha1.MachineInstance, at Attempt, recovery Ending) runtimev1alpha1.FenceReason {
	switch {
	case recovery != "":
		return runtimev1alpha1.FenceReason(recovery)
	case at.TargetLost != "" || a.Status.Execution.FenceReason == runtimev1alpha1.FenceReasonHostLost:
		return runtimev1alpha1.FenceReasonHostLost
	}
	return runtimev1alpha1.FenceReasonReleaseUnsure
}

// hostAlive reports whether a's cell is there and lists the host that it last had the
// Machine on, and not as lost. That host may have rebooted since: whatever ran there is
// over then, and the host is alive all the same.
func (r *Reconciler) hostAlive(ctx context.Context, a *runtimev1alpha1.MachineInstance) (bool, error) {
	ref := a.Status.Execution.HostRef
	if ref == nil || a.Spec.CellRef == nil {
		return false, nil
	}
	cell := &computev1alpha1.ComputeCell{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: a.Spec.CellRef.Name}, cell); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return cell.UID == a.Spec.CellRef.UID && !meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost) &&
		slices.ContainsFunc(cell.Status.Hosts, func(h computev1alpha1.CellHost) bool { return h.Name == ref.Name && h.UID == ref.UID && !h.Lost }), nil
}

// giveUpLive takes the attempt back for cause. After the hand-off the order is withdrawn,
// and a's cell says whether that was in time.
func (r *Reconciler) giveUpLive(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, recovery Ending, cause Cause) (ctrl.Result, error) {
	next := rollingBack(m.Status.Migration, cause)
	if res, err := r.setMigration(ctx, m, next, ptr.To(MigrationProgress(next))); err != nil || !res.IsZero() {
		return res, err
	}
	if next.HandedOff != "" {
		return ctrl.Result{RequeueAfter: staleRetry}, r.withdraw(ctx, a, next.HandedOff, next.AttemptID)
	}
	return r.undoLive(ctx, m, a, recovery)
}

// undoLive ends an attempt whose guest never left a's cell. The order goes, and the
// instance controller deletes the place and the prepared range, whose release ends that
// range alone at every backend.
//
// A recovery does not wait for that here, but the Machine's next range does: a backend
// delegates none while the prepared one is active. If an operator ordered the recovery, its
// Fence ends that one too (preparedFor). Else the other cell lets go of it by itself. If it is Lost, central lets go in its place, but only as long as the Machine's
// epoch is below the prepared one (preparedStateOf). A release that is slower than the
// recovery waits for an operator to confirm that cell's exclusion as well, and the Machine
// says so (Recovery=AwaitingExclusion).
func (r *Reconciler) undoLive(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, recovery Ending) (ctrl.Result, error) {
	st := m.Status.Migration
	if err := r.withdraw(ctx, a, "", ""); err != nil {
		return ctrl.Result{}, err
	}
	if recovery == "" {
		p, err := r.assignmentOf(ctx, m, instance.PreparedEpoch(m))
		if err != nil {
			return ctrl.Result{}, err
		}
		if p != nil {
			if why, err := r.releaseRefused(ctx, p); err != nil {
				return ctrl.Result{}, err
			} else if why != "" {
				return r.tookOverUnasked(ctx, m, p, why)
			}
		}
		for _, epoch := range []int64{st.TargetEpoch, instance.PreparedEpoch(m)} {
			if left, err := r.epochLeft(ctx, m, epoch); err != nil || left {
				return ctrl.Result{RequeueAfter: staleRetry}, err
			}
		}
	}
	return r.endMigration(ctx, m, MigrationRolledBack(st.Message))
}

// handedTo ends the attempt at p, whose cell has the Machine: its epoch is the
// Machine's from now on. What the source's cell still has goes with its assignment. why
// is shown with it.
func (r *Reconciler) handedTo(ctx context.Context, m *computev1alpha1.Machine, p *runtimev1alpha1.MachineInstance, why string) (ctrl.Result, error) {
	next := *m.Status.Migration
	next.Phase, next.Message = computev1alpha1.MigrationPhaseSwitchingOver, why
	if res, err := r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next))); err != nil || !res.IsZero() {
		return res, err
	}
	return r.advanceTo(ctx, m, p.Spec.Epoch)
}

// tookOverUnasked goes on at p although the guest was never ordered there: the backend by
// which the Machine changes hands says that p's range is the valid one (why). The Machine is
// p's then, as it is after any handover. While p's cell is Lost that waits for the word of
// an operator: what follows cuts both cells off, and should the backend be wrong, the
// Machine runs on in the cell that has it.
func (r *Reconciler) tookOverUnasked(ctx context.Context, m *computev1alpha1.Machine, p *runtimev1alpha1.MachineInstance, why string) (ctrl.Result, error) {
	msg := fmt.Sprintf("the backend of volume grant %s says that cell %s has the Machine, although its guest was not ordered there (%s)", decidingGrant(p), cellName(p), why)
	_, err := r.exclusionHold(ctx, m, p.Spec.Epoch)
	if held, ok := errors.AsType[*awaitingExclusion](err); ok {
		next := *m.Status.Migration
		next.Message = fmt.Sprintf("%s. That cell is Lost (loss %s), and nothing is cut off. To start the Machine anew from its disks, make sure that nothing runs there and annotate the ComputeCell %s=%s",
			msg, held.loss, computev1alpha1.AnnotationExclusionConfirmed, held.loss)
		return r.setMigration(ctx, m, &next, ptr.To(MigrationProgress(&next)))
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	ctrl.LoggerFrom(ctx).Info("the target of a migration that was given up took over", "assignment", p.Name, "why", why)
	return r.handedTo(ctx, m, p, msg)
}

// decide has the backend of the first disk say who has the Machine, whose assignment is a:
// a Fence up to the start of the range that p prepared. If p's cell has it, the backend
// refuses to end that range in the middle, and the Machine goes on there. Otherwise both
// ranges are over, and the attempt with them: the Machine starts anew, from its disks, at
// an epoch above both.
func (r *Reconciler) decide(ctx context.Context, m *computev1alpha1.Machine, a, p *runtimev1alpha1.MachineInstance, why string, reason runtimev1alpha1.FenceReason) (ctrl.Result, error) {
	st := m.Status.Migration
	if p == nil {
		return ctrl.Result{RequeueAfter: staleRetry}, fmt.Errorf("the prepared assignment of epoch %d is gone, and the guest may have left for it", instance.PreparedEpoch(m))
	}
	f, err := r.decisionPastCache(ctx, m, p.Spec.Epoch)
	if err == nil && f == nil {
		f, err = r.createDecision(ctx, m, a, p, reason)
	}
	if end, ok := awaitsEnd(err); ok {
		return r.showEnding(ctx, m, end)
	}
	if err != nil || f == nil {
		return ctrl.Result{RequeueAfter: staleRetry}, err
	}
	if yielded(f) {
		return r.handedTo(ctx, m, p, "")
	}
	if missing, failed := Unenforced(f); len(missing) > 0 || len(failed) > 0 {
		c := MigrationProgress(st)
		c.Message += fmt.Sprintf("; %s, so Fence %s decides whether cell %s has the Machine", why, f.Name, cellName(p))
		for _, e := range failed {
			c.Message += fmt.Sprintf("; %s: %s", e.Name, e.Message)
		}
		return r.setMigration(ctx, m, st, &c)
	}
	if !Complete(f) {
		return ctrl.Result{RequeueAfter: staleRetry}, r.complete(ctx, f)
	}
	return r.endMigration(ctx, m, MigrationRolledBack(why+"; the Machine starts anew"))
}

// preparedState is how the range that a live migration prepared may end.
type preparedState int

const (
	// preparedNot: nothing prepared a, or its cell may have the Machine. It ends as any
	// range does.
	preparedNot preparedState = iota
	// preparedOpen: the attempt still decides who has the Machine.
	preparedOpen
	// preparedInVain: a's cell never got the guest and never will, so its range was
	// never valid. Only its release ends it, and never a Fence of its own, which would end
	// every range below it as well: the cell that has the Machine writes under one of those.
	// The one that ends that range on an operator's order ends this one too (preparedFor).
	preparedInVain
)

// preparedStateOf is the one place that decides between the two, whatever ends a: an attempt that
// was given up, the loss of a's cell, or the deletion of the Machine. It goes by the
// Machine as the apiserver has it. The order to send the guest is on record there
// (handedOff) before anybody gives it, by a write that fails on a Machine that changed
// since it was read. So once the attempt is on its way back without one, or is over, or
// the Machine is being deleted without one, none follows.
func (r *Reconciler) preparedStateOf(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (preparedState, error) {
	if a.Spec.Delegation == nil || a.Spec.Delegation.From == nil {
		return preparedNot, nil
	}
	live, err := r.machinePastCache(ctx, m)
	if err != nil || live == nil || a.Spec.Epoch <= live.Status.Epoch {
		return preparedNot, err
	}
	st, deleted := live.Status.Migration, !live.DeletionTimestamp.IsZero()
	switch {
	case tookOver(st, a):
		return preparedNot, nil
	case !computev1alpha1.MigrationActive(st) || instance.PreparedEpoch(live) != a.Spec.Epoch:
		return preparedInVain, nil
	case st.HandedOff == "" && deleted:
		// Nobody follows the attempt any more, so its cell's loss counts if it took over.
		if why, err := r.releaseRefused(ctx, a); err != nil || why != "" {
			return preparedNot, err
		}
		return preparedInVain, nil
	case st.HandedOff == "" && st.Phase == computev1alpha1.MigrationPhaseRollingBack:
		return preparedInVain, nil
	case deleted:
		return preparedNot, nil
	}
	return preparedOpen, nil
}

// endPrepared ends a's range, which was prepared in vain, by its release. The agent of
// a's cell holds the grants until nothing of them is left there. If that cell is Lost,
// central lets go in its place: nothing there ever had the right to write, so no word of it is
// needed, nor of an operator.
//
// Each grant says that it is taken back before it is deleted, here or by the instance
// controller, which prunes what an attempt left. So the backend refuses,
// whatever central's record says, if a's cell took over (releaseRefused).
func (r *Reconciler) endPrepared(ctx context.Context, a *runtimev1alpha1.MachineInstance) (endState, error) {
	if err := r.withdrawGrants(ctx, a, true); stale(err) {
		return endState{again: ctrl.Result{RequeueAfter: staleRetry}}, nil
	} else if err != nil {
		return endState{}, err
	}
	lost, err := r.onLostCell(ctx, a)
	if err == nil && lost {
		err = r.dropPreparedHolds(ctx, a)
	}
	if err != nil {
		return endState{}, err
	}
	return r.endByRelease(ctx, a, nil)
}

// withdrawGrants records on a's base grants whether they are taken back as only prepared.
// One that is being deleted is never marked any more: either it is already, or central
// found out that a's cell took over, and took the mark off for good.
func (r *Reconciler) withdrawGrants(ctx context.Context, a *runtimev1alpha1.MachineInstance, withdrawn bool) error {
	grants, err := r.records().BaseGrants(ctx, a)
	if err != nil {
		return err
	}
	for _, g := range grants {
		if d := delegationOf(g); d == nil || d.Withdrawn == withdrawn || withdrawn && !g.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.records().SetWithdrawn(ctx, g, withdrawn); err != nil {
			return err
		}
	}
	return nil
}

// onLostCell reports whether the apiserver shows a's cell Lost.
func (r *Reconciler) onLostCell(ctx context.Context, a *runtimev1alpha1.MachineInstance) (bool, error) {
	if a.Spec.CellRef == nil {
		return false, nil
	}
	c := &computev1alpha1.ComputeCell{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: a.Spec.CellRef.Name}, c); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return c.UID == a.Spec.CellRef.UID && meta.IsStatusConditionTrue(c.Status.Conditions, computev1alpha1.ConditionLost), nil
}

// dropPreparedHolds drops the cell agent's hold on a's base grants that are being deleted,
// if they say themselves that they were prepared beside the same range as a. The one of
// the subject by which the Machine would have changed hands goes first, and the others
// only once its backend released it: should a's cell have taken over against all that is
// on record, that backend refuses, and nothing else has gone.
func (r *Reconciler) dropPreparedHolds(ctx context.Context, a *runtimev1alpha1.MachineInstance) error {
	grants, err := r.records().BaseGrants(ctx, a)
	if err != nil {
		return err
	}
	drop := func(g client.Object) error {
		if from := takesOverFrom(g); from == nil || from.AssignmentUID != a.Spec.Delegation.From.AssignmentUID {
			ctrl.LoggerFrom(ctx).Info("the grant of a lost migration target stays held: it was not prepared beside the Machine's range", "grant", g.GetName())
			return nil
		}
		return r.dropCellAgentHold(ctx, g)
	}
	first := decidingGrant(a)
	for _, s := range instance.RecordOf(a) {
		i := slices.IndexFunc(grants, func(g client.Object) bool { return s.Of(g) })
		if i < 0 {
			return nil // it is made again to be released, and nobody holds that one
		}
		if g := grants[i]; g.GetName() == first && !instance.Released(g) {
			return drop(g)
		}
	}
	for _, g := range grants {
		if err := drop(g); err != nil {
			return err
		}
	}
	return nil
}

// takesOverFrom is what the base grant g was prepared beside, nil if nothing.
func takesOverFrom(g client.Object) *runtimev1alpha1.DelegationSource {
	if d := delegationOf(g); d != nil {
		return d.From
	}
	return nil
}

func delegationOf(g client.Object) *runtimev1alpha1.EpochDelegation {
	switch g := g.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return g.Spec.Delegation
	case *runtimev1alpha1.NetworkAttachment:
		return g.Spec.Delegation
	}
	return nil
}

// decidingGrant is the name of the grant by which a Machine changes hands: that of a's
// first disk. There is one: a Machine has a volume, and keeps the one that it boots from.
func decidingGrant(a *runtimev1alpha1.MachineInstance) string {
	if len(a.Spec.Volumes) == 0 {
		return ""
	}
	return a.Spec.Volumes[0].AttachmentName
}

// releaseRefused is what the backend of a's deciding grant says if it does not take it back
// because a's cell took over, although nobody ordered the guest there, "" otherwise. Once
// central knows, it releases the grant like any other, and the backend waits for a holder.
func (r *Reconciler) releaseRefused(ctx context.Context, a *runtimev1alpha1.MachineInstance) (string, error) {
	grants, err := r.records().BaseGrants(ctx, a)
	if err != nil {
		return "", err
	}
	for _, g := range grants {
		if g.GetName() != decidingGrant(a) || g.GetDeletionTimestamp().IsZero() {
			continue
		}
		if c := meta.FindStatusCondition(grantConditions(g), runtimev1alpha1.ConditionDelegated); c != nil && c.Status == metav1.ConditionFalse &&
			(c.Reason == runtimev1alpha1.ReasonDelegationTakenOver || c.Reason == runtimev1alpha1.ReasonReleaseRequired) {
			return c.Message, nil
		}
	}
	return "", nil
}

func grantConditions(g client.Object) []metav1.Condition {
	switch g := g.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return g.Status.Conditions
	case *runtimev1alpha1.NetworkAttachment:
		return g.Status.Conditions
	}
	return nil
}

// yielded: the backend refused f, as p's range is the valid one.
func yielded(f *runtimev1alpha1.Fence) bool {
	return slices.ContainsFunc(f.Status.Enforcers, func(e runtimev1alpha1.FenceEnforcerStatus) bool {
		return e.Phase == runtimev1alpha1.FenceEnforcerFailed && e.ObservedGeneration == f.Generation &&
			strings.HasPrefix(e.Message, runtimev1alpha1.ReasonDelegatedRangeNotCovered+":")
	})
}

// createDecision creates the Fence of decide, or returns the one created meanwhile. It
// says of the lost hosts what a Fence of a's range would.
func (r *Reconciler) createDecision(ctx context.Context, m *computev1alpha1.Machine, a, p *runtimev1alpha1.MachineInstance, reason runtimev1alpha1.FenceReason) (*runtimev1alpha1.Fence, error) {
	cut, err := r.delegationCut(ctx, m, a)
	if err != nil {
		return nil, err
	}
	if reason == runtimev1alpha1.FenceReasonReleaseUnsure {
		alive, err := r.hostAlive(ctx, a)
		if err != nil {
			return nil, err
		}
		if alive {
			cut = HostCut{} // also of one that rebooted: nothing else on it is to be cut off
		} else {
			reason = runtimev1alpha1.FenceReasonHostLost // since its cell spoke
		}
	}
	if err := nameable(a, cut); err != nil {
		return nil, err
	}
	f, err := r.decisionFor(ctx, m, a, p, cut, reason)
	if err != nil {
		return nil, err
	}
	// An earlier one that has ended is not made anew from an old cache.
	if live, err := r.machinePastCache(ctx, m); err != nil || live == nil || live.Status.Epoch != m.Status.Epoch ||
		!computev1alpha1.MigrationActive(live.Status.Migration) || live.Status.Migration.AttemptID != m.Status.Migration.AttemptID {
		return nil, err
	}
	if err := r.Create(ctx, f, client.FieldOwner(FieldManager)); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return r.decisionPastCache(ctx, m, p.Spec.Epoch)
		}
		return nil, fmt.Errorf("creating the fence that decides who has %s: %w", m.Name, err)
	}
	return f, nil
}

// decisionFor is the Fence of decide, of p's first disk, by which the Machine changes hands. It
// names the cells of a and p, and the host of each (nameCells).
func (r *Reconciler) decisionFor(ctx context.Context, m *computev1alpha1.Machine, a, p *runtimev1alpha1.MachineInstance, cut HostCut, reason runtimev1alpha1.FenceReason) (*runtimev1alpha1.Fence, error) {
	grants, err := r.records().BaseGrants(ctx, p)
	if err != nil {
		return nil, err
	}
	first := decidingGrant(p)
	i := slices.IndexFunc(grants, func(g client.Object) bool { return g.GetName() == first })
	if first == "" || i < 0 {
		return nil, fmt.Errorf("assignment %s has no grant %q to decide by", p.Name, first)
	}
	record := instance.RecordOf(p)
	s := slices.IndexFunc(record, func(s instance.Subject) bool { return s.Of(grants[i]) })
	if s < 0 {
		return nil, fmt.Errorf("grant %s is not in the record of assignment %s", first, p.Name)
	}
	labels := map[string]string{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelMachine:    m.Name,
		runtimev1alpha1.LabelEpoch:      fmt.Sprint(p.Spec.Epoch),
	}
	cells, hosts := nameCells(a, p)
	maps.Copy(labels, cells)
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Labels: labels, Annotations: hosts, Finalizers: []string{FinalizerRelease},
			Name:            runtimev1alpha1.DecisionFenceName(runtimev1alpha1.MachineReference{Name: m.Name, UID: m.UID}, p.Spec.Epoch),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: computev1alpha1.SchemeGroupVersion.String(), Kind: "Machine", Name: m.Name, UID: m.UID}}},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: m.Name, UID: m.UID}, Epoch: p.Spec.Epoch, Reason: reason,
			CellLost: cut.CellLost, HostAddresses: cut.Addresses, HostExclusionRequired: cut.Required,
		},
	}
	e := record[s]
	f.Spec.Enforcers = []string{runtimev1alpha1.VolumePoolEnforcer(e.Pool)}
	f.Spec.Volumes = []runtimev1alpha1.FenceVolume{{VolumeUID: e.VolumeUID, Pool: e.Pool, UpToEpoch: e.GrantEpoch()}}
	return f, nil
}
