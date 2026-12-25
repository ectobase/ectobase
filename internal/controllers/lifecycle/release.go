// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// ReasonStartedAnew is the reason of the Warning event for a Machine that starts
// from its volumes after a live migration that was to bring its memory along.
const ReasonStartedAnew = "StartedAnew"

// release ends m's epoch for good, for reason (status.release): from this write
// on nothing of the epoch is made again, and the instance controller deletes
// what there is. The write is guarded by the resourceVersion m was read at, so
// it and a rollback, or any other decision about the epoch, exclude each other.
// It records on m what it wrote. A Machine changed or gone since it was read is
// looked at again shortly.
func (r *Reconciler) release(ctx context.Context, m *computev1alpha1.Machine, reason computev1alpha1.MachineReleaseReason) (ctrl.Result, error) {
	if m.DeletionTimestamp.IsZero() {
		if err := r.holdDeletion(ctx, m); errors.Is(err, errStaleMachine) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		} else if err != nil {
			return ctrl.Result{}, err
		}
	}
	now := metav1.NewTime(r.now())
	obj := ReleaseStatus(m, reason, now)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if stale(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("releasing epoch %d of %s: %w", m.Status.Epoch, m.Name, err)
	}
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	m.Status.Release = &computev1alpha1.MachineRelease{Epoch: m.Status.Epoch, Reason: reason, Since: now.Rfc3339Copy()}
	if reason == computev1alpha1.ReleaseReasonMemoryDropped && r.Recorder != nil {
		why := MemoryDroppedMessage
		if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration); c != nil && c.Reason == computev1alpha1.ReasonRolledBack {
			why = c.Message // it names the hosts
		}
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, ReasonStartedAnew, "Release", "epoch %d: %s", m.Status.Epoch, why)
	}
	return ctrl.Result{}, nil
}

// released goes on with m's epoch, whose instance is inst and whose Fence is
// fence (nil if there is none), after its release. over reports that the epoch
// is over: its hosts let go of everything, or a Fence cut off those that never
// will. ended says which. Nothing but that ends the wait: no time does.
//
// A host that is lost meanwhile, whichever of m's epochs it had, the loss of the
// epoch's cell, and the operator's annotation have the epoch fenced, and so has a host
// that does not know whether every write arrived (see unsure). That Fence covers every
// grant that is left (see CoversEpoch).
func (r *Reconciler) released(ctx context.Context, m *computev1alpha1.Machine, fence *runtimev1alpha1.Fence) (ended Ended, over bool, res ctrl.Result, err error) {
	rel := m.Status.Release
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, insts, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return ended, false, res, fmt.Errorf("listing the instances of %s: %w", m.Name, err)
	}
	if fence == nil {
		waits, err := r.waitsFor(ctx, m, insts.Items)
		if err != nil {
			return ended, false, res, err
		}
		if waits == "" {
			return releasedBy(rel), true, res, nil
		}
		why, err := r.lossOf(ctx, m, insts.Items)
		if err != nil {
			return ended, false, res, err
		}
		if why == "" {
			// The events of what is left bring the next step.
			res, err := r.showEnd(ctx, m, Releasing(rel.Epoch, rel.Reason, waits))
			return ended, false, res, err
		}
		if fence, res, err = r.cutOff(ctx, m, why); fence == nil || err != nil {
			return ended, false, res, err
		}
		if why == EndingReleaseUnsure && r.Recorder != nil {
			says := CutOffMessage
			if !m.DeletionTimestamp.IsZero() {
				says = CutOffForGoodMessage
			}
			r.Recorder.Eventf(m, fence, corev1.EventTypeWarning, runtimev1alpha1.ReasonReleaseUnsure, "Fence", "epoch %d: %s", rel.Epoch, says(hostOf(m, insts.Items)))
		}
	}
	fence, res, err = r.enforced(ctx, m, fence)
	if fence == nil || err != nil {
		return ended, false, res, err
	}
	ended = fencedBy(fence)
	ended.Host = hostOf(m, insts.Items)
	return ended, true, res, nil
}

// lossOf is why m's released epoch has to be fenced, "" for nothing. A lost host
// counts only while a grant of its epoch is left that no Complete Fence covers:
// what an earlier recovery cut off is no reason to fence the epoch after it.
func (r *Reconciler) lossOf(ctx context.Context, m *computev1alpha1.Machine, insts []runtimev1alpha1.MachineInstance) (Ending, error) {
	if RecoveryAsked(m) {
		return EndingManual, nil
	}
	left, err := epochsLeft(ctx, r.Client, m)
	if err != nil {
		return "", err
	}
	var closed int64 // the epoch that was closed for that loss: the cell holds it back no longer
	if rel := m.Status.Release; rel != nil && rel.Reason == computev1alpha1.ReleaseReasonHostLost {
		closed = rel.Epoch
	}
	if slices.ContainsFunc(insts, func(inst runtimev1alpha1.MachineInstance) bool {
		return left.Has(inst.Spec.Epoch) && (HostLossRequested(&inst) || inst.Spec.Epoch == closed && HostLost(&inst))
	}) {
		return EndingHostLost, nil
	}
	for i := range insts {
		current := insts[i].Spec.Epoch == m.Status.Epoch
		if !left.Has(insts[i].Spec.Epoch) || !current && m.DeletionTimestamp.IsZero() {
			continue // what an earlier cell still holds is the operator's to cut off, unless m goes
		}
		if lost, _, err := r.cellLost(ctx, &insts[i]); err != nil {
			return "", err
		} else if lost && current {
			return EndingCellLost, nil
		} else if lost {
			return EndingHostLost, nil // CellLost is said of the epoch's own cell
		}
	}
	grants, err := listGrants(ctx, r.Client, m)
	if err != nil {
		return "", err
	}
	if unsure(grants) {
		return EndingReleaseUnsure, nil
	}
	return "", nil
}

// HandoverDeadline is how long the guest of a live migration, which stands still at its
// target, waits for the host that it left to let go of the volumes: a volume provider fences the
// source then, and between cells the source's cell does. No
// safety depends on it, as nothing writes at the target before the Fence is in effect.
const HandoverDeadline = 5 * time.Second

// unsure: of grants, those of an epoch that was released, only volumes are left that their
// providers did not release yet, and of each one the host let go without knowing whether
// every write arrived. Only a Fence ends that. While a host is still to let go of anything,
// it is waited for, so that the Fence takes no write from it. A live migration's source
// that had not confirmed every write when the target took over was cut off then, and its
// volume says the same (volumeprovider's showCutOff): it has no write left that could be
// taken.
func unsure(grants []client.Object) bool {
	left := slices.DeleteFunc(slices.Clone(grants), instance.Released)
	return len(left) > 0 && !slices.ContainsFunc(left, func(g client.Object) bool {
		v, ok := g.(*runtimev1alpha1.VolumeAttachment)
		if !ok || instance.IsBaseGrant(g) || g.GetDeletionTimestamp().IsZero() {
			return true
		}
		c := meta.FindStatusCondition(v.Status.Conditions, runtimev1alpha1.ConditionReady)
		return c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonReleaseUnsure
	})
}

// hostOf is the host that m's released epoch was on, as insts show it, "" if none does. An
// epoch whose guest came without its memory never wrote: what may be missing was on the host
// that it came from.
func hostOf(m *computev1alpha1.Machine, insts []runtimev1alpha1.MachineInstance) string {
	if st := m.Status.Migration; m.Status.Release.Reason == computev1alpha1.ReleaseReasonMemoryDropped && st != nil {
		return st.SourceHost
	}
	for i := range insts {
		if insts[i].Spec.Epoch == m.Status.Epoch {
			return insts[i].Status.Host
		}
	}
	return ""
}

// epochsLeft are the epochs of m that have a grant left which no Complete Fence
// covers, as reader shows them. A Fence or a grant the cache does not show yet
// enqueues m again.
func epochsLeft(ctx context.Context, reader client.Reader, m *computev1alpha1.Machine) (sets.Set[int64], error) {
	grants, err := listGrants(ctx, reader, m)
	if err != nil {
		return nil, err
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := reader.List(ctx, fences, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return nil, fmt.Errorf("listing fences: %w", err)
	}
	left := sets.New[int64]()
	for _, g := range grants {
		if e, ok := grantEpoch(g); ok && !slices.ContainsFunc(fences.Items, func(f runtimev1alpha1.Fence) bool { return Complete(&f) && Covers(&f, g) }) {
			left.Insert(e)
		}
	}
	return left, nil
}

// waitsFor says who has not let go yet of what m had, "" once nobody is left:
// the apiserver shows no grant of m's, of any epoch, and every instance gone or
// being deleted. But the target of the move that released the epoch, which only
// holds a place, stays (see instance.TargetOfRelease). insts are m's instances as the cache shows them.
func (r *Reconciler) waitsFor(ctx context.Context, m *computev1alpha1.Machine, insts []runtimev1alpha1.MachineInstance) (string, error) {
	waits, err := r.grantsLeft(ctx, r.Client, m, insts)
	if err != nil || waits != "" {
		return waits, err
	}
	waits, live, err := r.instanceLeft(ctx, m)
	if err != nil || waits != "" {
		return waits, err
	}
	return r.grantsLeft(ctx, r.APIReader, m, live)
}

// instanceLeft says which instance of m the apiserver shows that is not being
// deleted, "" for none, and which there are. The target that an offline move keeps
// (instance.TargetOfRelease) does not count: it only holds a place. Once there is
// none, no grant of m is created any more (the GrantAssignment admission), so a
// list of them read after this is complete.
func (r *Reconciler) instanceLeft(ctx context.Context, m *computev1alpha1.Machine) (string, []runtimev1alpha1.MachineInstance, error) {
	live := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, live, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return "", nil, fmt.Errorf("listing the instances of %s: %w", m.Name, err)
	}
	stays := instance.TargetOfRelease(m)
	for i := range live.Items {
		if live.Items[i].DeletionTimestamp.IsZero() && live.Items[i].Spec.Epoch != stays {
			return fmt.Sprintf("waiting for the deletion of the instance %s", live.Items[i].Name), nil, nil
		}
	}
	return "", live.Items, nil
}

// grantsLeft names the grants of m that reader shows, by the host that has to
// let go of them, with what a backend says of one that waits for a host's word.
func (r *Reconciler) grantsLeft(ctx context.Context, reader client.Reader, m *computev1alpha1.Machine, insts []runtimev1alpha1.MachineInstance) (string, error) {
	hosts := map[int64]string{}
	for i := range insts {
		if h := insts[i].Status.Host; h != "" {
			if HostLost(&insts[i]) {
				h += ", which is lost,"
			}
			hosts[insts[i].Spec.Epoch] = h
		}
	}
	held, said := map[string][]string{}, sets.New[string]()
	grants, err := listGrants(ctx, reader, m)
	if err != nil {
		return "", err
	}
	for _, g := range grants {
		var what string
		var conditions []metav1.Condition
		switch g := g.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			what, conditions = "interface "+g.Spec.Interface, g.Status.Conditions
		case *runtimev1alpha1.VolumeAttachment:
			what, conditions = "volume "+g.Spec.VolumeRef.Name, g.Status.Conditions
		}
		epoch, _ := grantEpoch(g)
		held[hosts[epoch]] = append(held[hosts[epoch]], what)
		if c := meta.FindStatusCondition(conditions, runtimev1alpha1.ConditionReady); c != nil && c.Status == metav1.ConditionFalse &&
			(c.Reason == runtimev1alpha1.ReasonReleaseRequired || c.Reason == runtimev1alpha1.ReasonReleaseUnsure) {
			said.Insert(fmt.Sprintf("%s: %s", what, c.Message))
		}
	}
	if len(held) == 0 {
		return "", nil
	}
	parts := make([]string, 0, len(held))
	for host, what := range held {
		who := "host " + host
		if host == "" {
			who = "the providers"
		}
		slices.Sort(what)
		parts = append(parts, fmt.Sprintf("waiting for %s to let go of %s", who, strings.Join(slices.Compact(what), ", ")))
	}
	slices.Sort(parts)
	msg := strings.Join(parts, "; ")
	for _, s := range sets.List(said) {
		msg += "; " + s
	}
	return fmt.Sprintf("%s. If that cannot happen, an operator can annotate %s=%d to cut it off", msg, computev1alpha1.AnnotationRecover, m.Status.Epoch), nil
}

// showEnd shows c, how far the end of m's epoch is: on its attempt for a move,
// in the Recovery condition otherwise.
func (r *Reconciler) showEnd(ctx context.Context, m *computev1alpha1.Machine, c metav1.Condition) (ctrl.Result, error) {
	if computev1alpha1.MigrationActive(m.Status.Migration) && m.DeletionTimestamp.IsZero() {
		return r.moveMessage(ctx, m, c.Message)
	}
	return r.setRecovery(ctx, m, m.Status.Epoch, c)
}

// advanceReleased goes on with m, whose epoch is released and whose Fence is
// fence (nil if there is none), to its next epoch: an offline migration's
// target, or the next after a recovery, which backs off like any other. The
// write that takes the epoch removes the release. A target that lost its place
// meanwhile, or never had one (see driveOffline), is given up for a new epoch,
// which is placed as any other: the source is gone, so there is no way back.
// inst is the epoch's instance, nil if it is gone.
func (r *Reconciler) advanceReleased(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, fence *runtimev1alpha1.Fence) (ctrl.Result, error) {
	st := m.Status.Migration
	if computev1alpha1.MigrationActive(st) && m.Status.Release.Reason != computev1alpha1.ReleaseReasonMigration {
		// The recovery of a source that had not answered: its attempt ends here
		// if the pass that released the epoch did not get to it.
		if res, err := r.endMigration(ctx, m, MigrationRolledBack(st.Message)); err != nil || !res.IsZero() {
			return res, err
		}
		st = m.Status.Migration
	}
	if m.Status.Release.Reason == computev1alpha1.ReleaseReasonHostLost {
		// A move that is asked for now is answered like one before the closing.
		if res, err := r.blockWhileRecovering(ctx, m, inst); err != nil || !res.IsZero() {
			return res, err
		}
	}
	ended, over, res, err := r.released(ctx, m, fence)
	if err != nil || !over {
		return res, err
	}
	if computev1alpha1.MigrationActive(st) {
		target, err := r.currentInstance(ctx, m, st.TargetEpoch)
		if err != nil {
			return ctrl.Result{}, err
		}
		why, err := r.targetLost(ctx, target)
		if err != nil {
			return ctrl.Result{}, err
		}
		if why == "" && !placed(target) {
			why = "the target has no place"
		}
		if why != "" {
			why = fmt.Sprintf("%s: the Machine goes on at epoch %d, which is placed anew", why, NextEpoch(m))
			if ended.Unsure {
				why += "; " + CutOffMessage(st.SourceHost)
			}
			c := MigrationRolledBack(why)
			res, err := r.endMigration(ctx, m, c)
			if err != nil || !res.IsZero() {
				return res, err
			}
			return r.advanceTo(ctx, m, NextEpoch(m))
		}
		if st.Phase != computev1alpha1.MigrationPhaseSwitchingOver {
			next := *st
			next.Phase, next.Message = computev1alpha1.MigrationPhaseSwitchingOver, ""
			if ended.Unsure {
				next.Message = CutOffMessage(st.SourceHost)
			}
			c := MigrationProgress(&next)
			if res, err := r.setMigration(ctx, m, &next, &c); err != nil || !res.IsZero() {
				return res, err
			}
		}
		return r.advanceTo(ctx, m, st.TargetEpoch)
	}
	if m.Status.Release.Reason == computev1alpha1.ReleaseReasonMigration {
		// Its attempt ended above: a planned move, which waits for no backoff.
		return r.advanceTo(ctx, m, NextEpoch(m))
	}
	return r.recoverPast(ctx, m, ended, NextEpoch(m), RecoveryAsked(m))
}

// recoverPast moves m past its epoch, which ended, to epoch next, once its
// backoff allows (see NextAdvance), or at once: the operator asked.
func (r *Reconciler) recoverPast(ctx context.Context, m *computev1alpha1.Machine, ended Ended, next int64, atOnce bool) (ctrl.Result, error) {
	if last := m.Status.LastRecovery; last != nil && !atOnce {
		at := NextAdvance(last.AdvancedAt.Time, ended.At.Time, last.EndedAt.Time, r.backoff(), r.maxBackoff())
		if wait := at.Sub(r.now()); wait > 0 {
			res, err := r.setRecovery(ctx, m, m.Status.Epoch, BackingOff(ended, at, next))
			if err != nil || res.RequeueAfter > 0 {
				return res, err
			}
			return ctrl.Result{RequeueAfter: wait}, nil
		}
	}
	if err := r.Status().Apply(ctx, RecoveredStatus(m, ended, next, metav1.NewTime(r.now())), client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || applyutil.IsGone(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("advancing %s to epoch %d: %w", m.Name, next, err)
	}
	return ctrl.Result{}, nil
}
