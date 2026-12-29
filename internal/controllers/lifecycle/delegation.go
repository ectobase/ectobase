// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/index"
)

// A delegated Machine's epoch is an assignment, and its cell decides about
// its host. Central ends the delegation, for a Lost cell, by the operator's
// order, for a move or because the Machine is deleted, and only then takes
// the next epoch (contracts note, sections 2.4 and 2.5):
//
//	Revoking (with its reason) → the Fence of the whole range, a copy of the
//	frozen record → Complete → Revoked → the next epoch
//
//	Revoking (without one: it is deleted) → each base grant is released →
//	Revoked, once the record is empty
//
// Every step reads the assignment past the cache, and every write of its
// phase is guarded by the resourceVersion of that read. So a pass resumes
// after any write, and a deposed controller's late write loses. A pass that has
// nothing to do is told by the cache (see atRest).

func (r *Reconciler) records() instance.Records {
	return instance.Records{Client: r.Client, Reader: r.APIReader, Owner: client.FieldOwner(FieldManager)}
}

// assignmentOf reads the assignment of m's epoch past the cache, nil if there
// is none of m.
func (r *Reconciler) assignmentOf(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.MachineInstance, error) {
	a := &runtimev1alpha1.MachineInstance{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: instance.InstanceName(m, epoch)}, a); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading the assignment of epoch %d: %w", epoch, err)
	}
	if a.Spec.MachineRef.UID != m.UID || a.Spec.Epoch != epoch || a.Spec.Role != runtimev1alpha1.RoleAssignment {
		return nil, nil
	}
	return a, nil
}

// reconcileDelegated drives the delegated Machine m at its epoch. earlier is what a range
// beside or below m's waits for (releaseEnded).
func (r *Reconciler) reconcileDelegated(ctx context.Context, m *computev1alpha1.Machine, earlier endState) (ctrl.Result, error) {
	if r.atRest(ctx, m, earlier) {
		return ctrl.Result{}, nil
	}
	return r.passDelegated(ctx, m, earlier)
}

func (r *Reconciler) passDelegated(ctx context.Context, m *computev1alpha1.Machine, earlier endState) (ctrl.Result, error) {
	a, err := r.assignmentOf(ctx, m, m.Status.Epoch)
	if err != nil || a == nil {
		// The instance controller creates it, which enqueues m.
		return ctrl.Result{}, err
	}
	p, err := r.preparedBeside(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.showExecution(ctx, m, a, p); stale(err) {
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	if res, err := r.recordReschedule(ctx, m, a); err != nil || !res.IsZero() {
		return res, err
	}
	if !instance.DelegationEnding(a) {
		if res, ending, err := r.decideEnd(ctx, m, a); err != nil || !ending {
			if err == nil && earlier.awaitsOperator() && instance.DelegationPhaseOf(a) == runtimev1alpha1.DelegationPhasePreparing {
				// No backend delegates m's range before that one is over.
				return r.showEnding(ctx, m, earlier)
			}
			return res, err
		}
	}
	if instance.DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseRevoked {
		end, err := r.endDelegation(ctx, m, a)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !end.revoked {
			return r.showEnding(ctx, m, end)
		}
	}
	return r.nextDelegation(ctx, m, a)
}

// decideEnd decides whether the delegation of m's epoch, the assignment a,
// is to be ended, and if so writes Revoking with the reason, once everything
// the Fence waits for holds: a Lost cell's exclusion is confirmed, and the
// machine of a planned move was stopped, or had its time to. From that write
// on there is no way back, and the Fence follows from a alone.
func (r *Reconciler) decideEnd(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (res ctrl.Result, ending bool, err error) {
	reason, late, err := r.endReason(ctx, m, a)
	if err != nil {
		return ctrl.Result{}, false, err
	}
	// What its cell gave away or back, and no other one has, starts anew: there is nothing to move.
	left := (LeftItsCell(a) || GaveBack(a)) && !computev1alpha1.MigrationActive(m.Status.Migration)
	if !left && a.DeletionTimestamp.IsZero() {
		if left, err = r.neverRanOutdated(ctx, m, a); err != nil {
			return ctrl.Result{}, false, err
		}
	}
	if a.DeletionTimestamp.IsZero() && !left {
		if reason == "" {
			held, res, err := r.showHeld(ctx, m, a)
			if err != nil || !res.IsZero() || held && !computev1alpha1.MigrationActive(m.Status.Migration) {
				return res, false, err
			}
		}
		stopped, res, handled, err := r.moveDelegated(ctx, m, a, reason)
		if err != nil || handled {
			return res, false, err
		}
		if stopped {
			// Its host is alive and lets go: nothing is fenced.
			return r.writeRevoking(ctx, a, "")
		}
	}
	if reason == "" && late == "" && a.DeletionTimestamp.IsZero() && left {
		return r.writeRevoking(ctx, a, "")
	}
	switch {
	case reason != "":
	case !a.DeletionTimestamp.IsZero():
		// Released, not fenced: its cell answers.
		return r.writeRevoking(ctx, a, "")
	case late != "":
		res, err := r.setRecovery(ctx, m, a.Spec.Epoch, PlacedOnLostCell(a.Spec.Epoch, late))
		return res, false, err
	default:
		res, err := r.settle(ctx, m, a)
		return res, false, err
	}
	cellGone, err := r.exclusionHold(ctx, m, a.Spec.Epoch)
	if held, ok := errors.AsType[*awaitingExclusion](err); ok {
		res, err := r.showEnding(ctx, m, endState{awaits: held})
		return res, false, err
	}
	if err != nil {
		return ctrl.Result{}, false, err
	}
	if reason == EndingCellLost && !cellGone {
		// The cache's cell is Lost, the apiserver's is not any more.
		return ctrl.Result{}, false, nil
	}
	return r.writeRevoking(ctx, a, runtimev1alpha1.FenceReason(reason))
}

// neverRanOutdated reports whether m names another network than a grant of its assignment a
// was made with, and nothing of a could run yet, as a backend has not accepted it. A grant
// keeps its network, so m would wait for ever for one that it named by mistake. A move that
// still leaves a gives m a new range anyway.
func (r *Reconciler) neverRanOutdated(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (bool, error) {
	if st := m.Status.Migration; instance.DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhasePreparing ||
		computev1alpha1.MigrationActive(st) && st.TargetEpoch > m.Status.Epoch {
		return false, nil
	}
	// The cache will do: what a grant was made with never changes, and an assignment that is
	// ended in vain costs m only its epochs.
	var grants []client.Object
	for _, iface := range m.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: a.Namespace, Name: instance.GrantName(m, a.Spec.Epoch, iface.Name)}, na); apierrors.IsNotFound(err) {
			continue
		} else if err != nil {
			return false, fmt.Errorf("reading the grant of the interface %s: %w", iface.Name, err)
		}
		if na.Spec.InstanceUID == a.UID {
			grants = append(grants, na)
		}
	}
	return len(instance.NetworksOutdated(m, grants)) > 0, nil
}

// endReason is why a's delegation must be ended by a Fence, "" for nothing:
//  1. the operator's recover annotation names the epoch, whatever its phase. On a Machine
//     that is being deleted it is about all that is left of it: also about the range that a
//     live migration prepared, whose epoch is above the Machine's
//  2. a Fence of the epoch exists: what it cut off is not handed back
//  3. the operator had the Machine recovered from its lost host although a's cell holds that
//     back (GoAhead), and that cell answers: only so is it known that the host is not back
//  4. a's cell is Lost, and a was placed there before (else late names it)
//
// What the cell reports of its hosts, their loss and their drain, is the
// cell's to act on.
func (r *Reconciler) endReason(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (reason Ending, late string, err error) {
	if RecoveryAsked(m) && (a.Spec.Epoch == m.Status.Epoch || !m.DeletionTimestamp.IsZero() && a.Spec.Epoch > m.Status.Epoch) {
		return EndingManual, "", nil
	}
	f, err := r.fencePastCache(ctx, m, a.Spec.Epoch)
	if err != nil && !errors.Is(err, errForeignFence) {
		return "", "", err
	}
	if f != nil {
		if f.Spec.Reason == runtimev1alpha1.FenceReasonCellLost {
			return EndingCellLost, "", nil
		}
		return EndingManual, "", nil
	}
	if GoAhead(m, a) {
		if cell, err := r.cellOf(ctx, a); err != nil || connected(cell) {
			return EndingManual, "", err
		}
	}
	lost, late, err := r.cellLost(ctx, a)
	if lost {
		reason = EndingCellLost
	}
	return reason, late, err
}

// writeRevoking writes a's phase Revoking with reason. ending is false if a
// changed since it was read: the pass is repeated on what it is then.
func (r *Reconciler) writeRevoking(ctx context.Context, a *runtimev1alpha1.MachineInstance, reason runtimev1alpha1.FenceReason) (res ctrl.Result, ending bool, err error) {
	err = r.records().Update(ctx, a, func(d *runtimev1alpha1.InstanceDelegationStatus) {
		d.Phase, d.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, reason
	})
	if stale(err) {
		return ctrl.Result{RequeueAfter: staleRetry}, false, nil
	}
	return ctrl.Result{}, err == nil, err
}

// stale reports whether err is a write refused because its object changed,
// or went, since it was read.
func stale(err error) bool { return apierrors.IsConflict(err) || (err != nil && applyutil.IsGone(err)) }

// endState is how far the end of a delegation is.
type endState struct {
	revoked bool
	// awaits is the Lost cell whose exclusion is not confirmed.
	awaits *awaitingExclusion
	// many are the addresses of a Lost cell, if no Fence can name them all.
	many *tooManyAddresses
	// fence is the Fence that waits for its enforcers, uncovered why it is
	// not one that ends the delegation.
	fence     *runtimev1alpha1.Fence
	uncovered string
	// on is the last host that the cell reported the Machine on, "" for none.
	on string
	// waits names what the cell still has to let go of.
	waits string
	// again is when to look again without an event.
	again ctrl.Result
}

// awaitsOperator: only an operator's word lets the delegation end.
func (e endState) awaitsOperator() bool { return e.awaits != nil || e.many != nil }

// endDelegation goes on with the end of a's delegation, whose phase is
// Revoking, as far as it can. m is a's Machine; of one that is gone only its
// reference is known.
func (r *Reconciler) endDelegation(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (endState, error) {
	if a.Status.Delegation.RevokeReason != "" {
		return r.endByFence(ctx, m, a)
	}
	switch state, err := r.preparedStateOf(ctx, m, a); {
	case err != nil:
		return endState{}, err
	case state == preparedOpen:
		return endState{waits: "waiting for the migration to say which cell has the Machine"}, nil
	case state == preparedInVain:
		return r.endPrepared(ctx, a)
	case a.Spec.Delegation.From != nil:
		// Its cell has the Machine, or may: what is released from here on is what it holds.
		if err := r.withdrawGrants(ctx, a, false); stale(err) {
			return endState{again: ctrl.Result{RequeueAfter: staleRetry}}, nil
		} else if err != nil {
			return endState{}, err
		}
	}
	// The cell may be Lost since, or the operator ask: what is left of the
	// record is then fenced.
	reason, _, err := r.endReason(ctx, m, a)
	if err != nil {
		return endState{}, err
	}
	var awaits *awaitingExclusion
	if reason != "" {
		cellGone, err := r.exclusionHold(ctx, m, a.Spec.Epoch)
		if held, ok := errors.AsType[*awaitingExclusion](err); ok {
			awaits = held
		} else if err != nil {
			return endState{}, err
		} else if cellGone || reason != EndingCellLost {
			err := r.records().Update(ctx, a, func(d *runtimev1alpha1.InstanceDelegationStatus) {
				d.RevokeReason = runtimev1alpha1.FenceReason(reason)
			})
			if stale(err) {
				return endState{again: ctrl.Result{RequeueAfter: staleRetry}}, nil
			}
			if err != nil {
				return endState{}, err
			}
			return r.endByFence(ctx, m, a)
		}
	}
	end, err := r.endByRelease(ctx, a, awaits)
	if c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); end.waits != "" && c != nil && c.Status == metav1.ConditionFalse {
		end.waits += ": " + c.Message // it knows the host, and the way out
	} else if end.waits != "" && !m.DeletionTimestamp.IsZero() && a.Spec.Epoch > m.Status.Epoch {
		end.waits += fmt.Sprintf(", to which it was to move. If a host there is lost and does not come back, an operator can annotate the Machine %s=%d to cut it off",
			computev1alpha1.AnnotationRecover, m.Status.Epoch)
	}
	return end, err
}

// endByRelease releases every subject of a's record, and writes Revoked once
// it is empty.
func (r *Reconciler) endByRelease(ctx context.Context, a *runtimev1alpha1.MachineInstance, awaits *awaitingExclusion) (endState, error) {
	end := endState{awaits: awaits}
	live, grants, err := r.records().Settle(ctx, a, true, func(instance.Subject, client.Object) bool { return true })
	switch {
	case stale(err) || (err == nil && live == nil):
		end.again = ctrl.Result{RequeueAfter: staleRetry}
		return end, nil
	case err != nil:
		return end, err
	case live.Status.Delegation.RevokeReason != "" || len(instance.RecordOf(live)) > 0:
		// The grants' events bring the next step.
		end.waits = fmt.Sprintf("waiting for cell %s to let go of %s", cellName(live), strings.Join(stillHeld(live, grants), ", "))
		return end, nil
	}
	return r.writeRevoked(ctx, a, live)
}

// stillHeld names the subjects of a's record for people: a volume by its name, which its
// grant among grants has, and by its UID, as the record does, if there is none.
func stillHeld(a *runtimev1alpha1.MachineInstance, grants []client.Object) []string {
	var held []string
	for _, s := range instance.RecordOf(a) {
		name := s.String()
		for _, g := range grants {
			if v, ok := g.(*runtimev1alpha1.VolumeAttachment); ok && s.Of(a, g) {
				name = "volume " + v.Spec.VolumeRef.Name
			}
		}
		held = append(held, name)
	}
	return held
}

// writeRevoked writes Revoked on what was read of a, live, and leaves that in
// a.
func (r *Reconciler) writeRevoked(ctx context.Context, a, live *runtimev1alpha1.MachineInstance) (endState, error) {
	err := r.records().Update(ctx, live, func(d *runtimev1alpha1.InstanceDelegationStatus) { d.Phase = runtimev1alpha1.DelegationPhaseRevoked })
	if stale(err) {
		return endState{again: ctrl.Result{RequeueAfter: staleRetry}}, nil
	}
	if err != nil {
		return endState{}, err
	}
	*a = *live
	return endState{revoked: true}, nil
}

// endByFence creates the Fence of a's whole range from the frozen record and
// the reason, unless it exists, completes it, and writes Revoked. Revoked
// goes by the record: only a Complete Fence of this assignment that names
// every entry, up to its end or above, counts.
func (r *Reconciler) endByFence(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (endState, error) {
	f, err := r.fencePastCache(ctx, m, a.Spec.Epoch)
	if err == nil && f == nil {
		f, err = r.createDelegationFence(ctx, m, a)
	}
	if end, ok := awaitsEnd(err); ok {
		return end, nil
	}
	switch {
	case errors.Is(err, errForeignFence):
		return endState{again: ctrl.Result{RequeueAfter: foreignRetry}}, nil
	case err != nil:
		return endState{}, err
	case f == nil:
		return endState{again: ctrl.Result{RequeueAfter: staleRetry}}, nil
	}
	open := endState{fence: f}
	if e := a.Status.Execution; e != nil && e.HostRef != nil {
		open.on = e.HostRef.Name
	}
	if open.uncovered = Uncovered(f, a); open.uncovered != "" {
		return open, nil
	}
	if missing, failed := Unenforced(f); len(missing) > 0 || len(failed) > 0 {
		if few, err := r.saysTooLittle(ctx, a, f); err != nil || !few {
			return open, err
		}
		cut, err := r.delegationCut(ctx, m, a)
		if end, ok := awaitsEnd(err); ok {
			return end, nil
		}
		if err == nil {
			_, err = r.grow(ctx, f, cut)
		}
		return open, err
	}
	if !Complete(f) {
		return endState{again: ctrl.Result{RequeueAfter: staleRetry}}, r.complete(ctx, f)
	}
	return r.writeRevoked(ctx, a, a)
}

// awaitsEnd is the state of a delegation whose Fence is held back by err: a Lost
// cell's exclusion or its many addresses.
func awaitsEnd(err error) (endState, bool) {
	if held, ok := errors.AsType[*awaitingExclusion](err); ok {
		return endState{awaits: held}, true
	}
	if held, ok := errors.AsType[*tooManyAddresses](err); ok {
		return endState{many: held}, true
	}
	return endState{}, false
}

// fencePastCache returns the Fence of m's epoch as the apiserver shows it, nil if there
// is none, and errForeignFence if the name is taken by a Fence that is not of
// this Machine (its machineRef UID) and this epoch.
func (r *Reconciler) fencePastCache(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.Fence, error) {
	return r.namedFence(ctx, m, epoch, FenceName(m, epoch))
}

// decisionPastCache is fencePastCache for the Fence of decide.
func (r *Reconciler) decisionPastCache(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.Fence, error) {
	return r.namedFence(ctx, m, epoch, runtimev1alpha1.DecisionFenceName(runtimev1alpha1.MachineReference{Name: m.Name, UID: m.UID}, epoch))
}

func (r *Reconciler) namedFence(ctx context.Context, m *computev1alpha1.Machine, epoch int64, name string) (*runtimev1alpha1.Fence, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: name}, f); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading the fence of epoch %d: %w", epoch, err)
	}
	if !fenceOfEpoch(f, m, epoch) {
		return nil, errForeignFence
	}
	return f, nil
}

// createDelegationFence creates the Fence that ends a's delegation, or returns
// the one created meanwhile.
func (r *Reconciler) createDelegationFence(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.Fence, error) {
	cut, err := r.delegationCut(ctx, m, a)
	if err == nil {
		err = nameable(a, cut)
	}
	if err != nil {
		return nil, err
	}
	prepared, err := r.preparedFor(ctx, m, a)
	if err != nil {
		return nil, err
	}
	fence := DelegationFenceFor(m, a, cut, prepared...)
	if err := r.Create(ctx, fence, client.FieldOwner(FieldManager)); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return r.fencePastCache(ctx, m, a.Spec.Epoch)
		}
		return nil, fmt.Errorf("creating the fence of epoch %d's delegation: %w", a.Spec.Epoch, err)
	}
	if m.ResourceVersion != "" {
		r.leftOut(m, fence, cut)
	}
	return fence, nil
}

// delegationCut is what the Fence that ends a's delegation says of its hosts. What
// asked for it may have gone since Revoking was written; a cell that is Lost now, and
// whose exclusion is not confirmed, still holds it back.
func (r *Reconciler) delegationCut(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (HostCut, error) {
	cellGone, err := r.exclusionHold(ctx, m, a.Spec.Epoch)
	switch {
	case err != nil:
		return HostCut{}, err
	case cellGone:
		return r.cellCut(ctx, a.Spec.CellRef)
	}
	return r.hostCut(ctx, a)
}

// cellCut is what the Fence of an assignment on the Lost cell ref says of its
// hosts: all of the cell's own addresses that central knows (OwnAddresses), as
// the Machine may run on any host there, and central knows only which one the
// cell reported last. They are of the cell's own list and of what its instances
// reflect. None is left out as shared: every host of the cell is lost, and what
// other cells state plays no part. Nor is a further exclusion required: the
// operator confirmed the cell's.
func (r *Reconciler) cellCut(ctx context.Context, ref *runtimev1alpha1.CellObjectReference) (HostCut, error) {
	cells := &computev1alpha1.ComputeCellList{}
	if err := r.APIReader.List(ctx, cells); err != nil {
		return HostCut{}, fmt.Errorf("listing the cells: %w", err)
	}
	inCell, err := notElsewhere(ref, cells.Items)
	if err != nil {
		return HostCut{}, err
	}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, instances, inCell); err != nil {
		return HostCut{}, fmt.Errorf("listing the instances: %w", err)
	}
	stated := sets.New[string]()
	for i := range cells.Items {
		if c := &cells.Items[i]; c.UID == ref.UID {
			for _, h := range c.Status.Hosts {
				stated.Insert(h.Addresses...)
			}
		}
	}
	for i := range instances.Items {
		if inst := &instances.Items[i]; inst.Spec.CellRef != nil && inst.Spec.CellRef.UID == ref.UID {
			stated.Insert(inst.Status.HostAddresses...)
		}
	}
	cut := HostCut{CellLost: true}
	cut.Addresses, cut.Foreign = OwnAddresses(sets.List(stated), ref.UID, cells.Items)
	return cut, nil
}

// nameable refuses to make a Fence for a that would have to name more addresses than it
// can (*tooManyAddresses). One that exists takes no further address (grow), so it is still
// told what else was lost.
func nameable(a *runtimev1alpha1.MachineInstance, cut HostCut) error {
	if n := len(cut.Addresses); n > MaxFenceAddresses {
		return &tooManyAddresses{epoch: a.Spec.Epoch, cell: cellName(a), n: n}
	}
	return nil
}

// preparedFor are the ranges that a live migration prepared to take over from a's, and that
// the Fence of a's ends as well. That is so if an operator orders the recovery: no backend
// gives out the next range while one of these stands, and only their release would end
// them, for which their cell has to answer.
//
// It holds only of the Machine's own epoch, with no attempt under way. Nobody but a's cell
// has the Machine then: a guest that may have left was decided about before (decide). Once
// the Machine is at the prepared range, the end of a's must not reach it.
func (r *Reconciler) preparedFor(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) ([]*runtimev1alpha1.MachineInstance, error) {
	if a.Status.Delegation.RevokeReason != runtimev1alpha1.FenceReasonManual {
		return nil, nil
	}
	live, err := r.machinePastCache(ctx, m)
	if err != nil || live == nil || live.Status.Epoch != a.Spec.Epoch || computev1alpha1.MigrationActive(live.Status.Migration) {
		return nil, err
	}
	all := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, all, client.InNamespace(a.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return nil, fmt.Errorf("listing the ranges prepared beside epoch %d: %w", a.Spec.Epoch, err)
	}
	var prepared []*runtimev1alpha1.MachineInstance
	for i := range all.Items {
		p := &all.Items[i]
		if d := p.Spec.Delegation; d != nil && d.From != nil && d.From.AssignmentUID == a.UID && len(instance.RecordOf(p)) > 0 {
			prepared = append(prepared, p)
		}
	}
	return prepared, nil
}

// withPrepared is a's record with those of prepared: every volume up to the end of its
// highest range, which counts epochs of its own, and every interface. upTo is the end of the
// highest range of the Machine.
func withPrepared(a *runtimev1alpha1.MachineInstance, prepared []*runtimev1alpha1.MachineInstance) (record *runtimev1alpha1.DelegatedSubjects, upTo int64) {
	record, upTo = &runtimev1alpha1.DelegatedSubjects{}, a.Spec.Delegation.UpToEpoch
	if s := a.Status.Delegation.Subjects; s != nil {
		record = s.DeepCopy()
	}
	for _, p := range prepared {
		upTo = max(upTo, p.Spec.Delegation.UpToEpoch)
		for _, v := range p.Status.Delegation.Subjects.Volumes {
			if i := slices.IndexFunc(record.Volumes, func(had runtimev1alpha1.FenceVolume) bool { return had.VolumeUID == v.VolumeUID && had.Pool == v.Pool }); i >= 0 {
				record.Volumes[i].UpToEpoch = max(record.Volumes[i].UpToEpoch, v.UpToEpoch)
			} else {
				record.Volumes = append(record.Volumes, v)
			}
		}
		for _, n := range p.Status.Delegation.Subjects.Plugins {
			i := slices.IndexFunc(record.Plugins, func(had runtimev1alpha1.FenceNetworkPlugin) bool { return had.Plugin == n.Plugin })
			if i < 0 {
				record.Plugins = append(record.Plugins, *n.DeepCopy())
				continue
			}
			for _, iface := range n.Interfaces {
				if !slices.Contains(record.Plugins[i].Interfaces, iface) {
					record.Plugins[i].Interfaces = append(record.Plugins[i].Interfaces, iface)
				}
			}
		}
	}
	return record, upTo
}

// DelegationFenceFor returns the Fence that ends the delegation of m's
// assignment a: a copy of its frozen record, for its whole range, with the
// reason of its Revoking. cut is what it says of the lost host or hosts. A record without
// an entry makes a Fence without an enforcer. It ends the ranges of prepared as well
// (preparedFor), each volume and interface up to the end of its own. It names each of their
// cells, and the host that each reported last (nameCells).
func DelegationFenceFor(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, cut HostCut, prepared ...*runtimev1alpha1.MachineInstance) *runtimev1alpha1.Fence {
	enforcers := sets.New[string]()
	record, upTo := withPrepared(a, prepared)
	burned := upTo
	if burned == a.Spec.Delegation.UpToEpoch {
		burned = 0
	}
	var network *runtimev1alpha1.FenceNetwork
	if len(record.Plugins) > 0 {
		interfaces := sets.New[string]()
		network = &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: upTo}
		for _, p := range record.Plugins {
			network.Plugins = append(network.Plugins, *p.DeepCopy())
			interfaces.Insert(p.Interfaces...)
			enforcers.Insert(p.Plugin)
		}
		network.Interfaces = sets.List(interfaces)
	}
	for _, v := range record.Volumes {
		enforcers.Insert(runtimev1alpha1.VolumePoolEnforcer(v.Pool))
	}
	labels := map[string]string{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelMachine:    m.Name,
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(a.Spec.Epoch, 10),
	}
	cells, hosts := nameCells(append([]*runtimev1alpha1.MachineInstance{a}, prepared...)...)
	maps.Copy(labels, cells)
	owner := metav1.OwnerReference{APIVersion: computev1alpha1.SchemeGroupVersion.String(), Kind: "Machine", Name: m.Name, UID: m.UID}
	if m.ResourceVersion == "" {
		// The Machine is gone: owned by it, the Fence would be collected.
		owner = metav1.OwnerReference{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: a.Name, UID: a.UID}
	}
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: a.Namespace, Name: FenceName(m, a.Spec.Epoch), Labels: labels, OwnerReferences: []metav1.OwnerReference{owner},
			// It must outlast its own deletion, a namespace's say: gone before
			// it is Complete, its enforcers would take it back.
			Finalizers: []string{FinalizerRelease}, Annotations: hosts},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef:         runtimev1alpha1.MachineReference{Name: m.Name, UID: m.UID},
			Epoch:              a.Spec.Epoch,
			Reason:             a.Status.Delegation.RevokeReason,
			BurnedUpToEpoch:    burned,
			DelegatedUpToEpoch: a.Spec.Delegation.UpToEpoch,
			AssignmentRef:      &runtimev1alpha1.AssignmentReference{Name: a.Name, UID: a.UID},
			Network:            network,
			Volumes:            record.Volumes,
			CellLost:           cut.CellLost,
			HostAddresses:      cut.Addresses,

			HostExclusionRequired: cut.Required,
		},
	}
	if enforcers.Len() > 0 {
		f.Spec.Enforcers = sets.List(enforcers)
	}
	return f
}

// endsDelegation reports whether f is the Fence of a delegation that still
// needs it: its assignment exists and is not Revoked, as the apiserver shows
// it.
func (r *Reconciler) endsDelegation(ctx context.Context, f *runtimev1alpha1.Fence) (bool, error) {
	ref := f.Spec.AssignmentRef
	if ref == nil {
		return false, nil
	}
	a, err := r.records().Assignment(ctx, client.ObjectKey{Namespace: f.Namespace, Name: ref.Name}, ref.UID)
	return a != nil && instance.DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseRevoked, err
}

// Uncovered says what the Fence f lacks to end the delegation of a, "" if
// nothing: it is of this assignment and its range, and names every entry of
// a's record, up to its end or above, with the enforcer that cuts it off.
func Uncovered(f *runtimev1alpha1.Fence, a *runtimev1alpha1.MachineInstance) string {
	if ref := f.Spec.AssignmentRef; ref == nil || ref.UID != a.UID {
		return "it is not of assignment " + string(a.UID)
	}
	if f.Spec.DelegatedUpToEpoch < a.Spec.Delegation.UpToEpoch {
		return fmt.Sprintf("it does not end the range up to epoch %d", a.Spec.Delegation.UpToEpoch)
	}
	var missing []string
	for _, s := range instance.RecordOf(a) {
		covered := false
		if s.VolumeUID != "" {
			covered = slices.Contains(f.Spec.Enforcers, runtimev1alpha1.VolumePoolEnforcer(s.Pool)) &&
				slices.ContainsFunc(f.Spec.Volumes, func(v runtimev1alpha1.FenceVolume) bool {
					return v.VolumeUID == s.VolumeUID && v.Pool == s.Pool && v.UpToEpoch >= s.UpToEpoch
				})
		} else if n := f.Spec.Network; n != nil && n.UpToEpoch >= a.Spec.Delegation.UpToEpoch && slices.Contains(f.Spec.Enforcers, s.Plugin) {
			covered = slices.ContainsFunc(n.Plugins, func(p runtimev1alpha1.FenceNetworkPlugin) bool {
				return p.Plugin == s.Plugin && slices.Contains(p.Interfaces, s.Interface)
			}) || (len(n.Plugins) == 0 && slices.Contains(n.Interfaces, s.Interface))
		}
		if !covered {
			missing = append(missing, s.String())
		}
	}
	if len(missing) > 0 {
		return "it does not cover " + strings.Join(missing, ", ")
	}
	return ""
}

// showEnding shows on m how far the end of its delegation is: in the
// Migration condition for a move, else in Recovery.
func (r *Reconciler) showEnding(ctx context.Context, m *computev1alpha1.Machine, end endState) (ctrl.Result, error) {
	epoch, again := m.Status.Epoch, end.again
	var c metav1.Condition
	switch {
	case end.awaits != nil:
		c = AwaitingExclusion(epoch, end.awaits.cell, end.awaits.loss)
		again = ctrl.Result{RequeueAfter: exclusionRetry}
	case end.many != nil:
		c = TooManyAddresses(end.many)
		again = ctrl.Result{RequeueAfter: exclusionRetry}
	case end.uncovered != "":
		c = metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonFenceFailed,
			Message: fmt.Sprintf("Fence %s does not end the delegation of epoch %d: %s", end.fence.Name, epoch, end.uncovered)}
	case end.fence != nil:
		c = Fencing(end.fence, end.on)
	case end.waits != "":
		c = metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonReleasing,
			Message: fmt.Sprintf("the delegation of epoch %d has ended; %s", epoch, end.waits)}
	default:
		return again, nil
	}
	res, err := r.showEnd(ctx, m, c)
	if err != nil || !res.IsZero() {
		return res, err
	}
	return again, nil
}

// moveMessage shows message on m's attempt in progress.
func (r *Reconciler) moveMessage(ctx context.Context, m *computev1alpha1.Machine, message string) (ctrl.Result, error) {
	next := *m.Status.Migration
	next.Message = message
	c := MigrationProgress(&next)
	return r.setMigration(ctx, m, &next, &c)
}

// nextDelegation takes the next epoch, and its range, of m, whose assignment
// a the apiserver shows Revoked: every backend ended a's delegation, or
// released everything it held. The write is guarded by the resourceVersion m
// was read at, whose epoch is a's. A Machine that cannot be delegated any
// more stays without an epoch that runs, and says why: it does not fall back
// to central recovery.
func (r *Reconciler) nextDelegation(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	st := m.Status.Migration
	if computev1alpha1.MigrationActive(st) && st.Phase == computev1alpha1.MigrationPhaseRollingBack {
		// It was given up, but its Revoking had been written: the move goes on
		// without the attempt's hints.
		if res, err := r.endMigration(ctx, m, MigrationRolledBack(st.Message)); err != nil || !res.IsZero() {
			return res, err
		}
		st = m.Status.Migration
	}
	moving, next := computev1alpha1.MigrationActive(st), NextEpoch(m)
	refused, err := r.ineligible(ctx, m, next)
	if err != nil {
		return ctrl.Result{}, err
	}
	reason := a.Status.Delegation.RevokeReason
	if refused != nil {
		message := fmt.Sprintf("the delegation of epoch %d has ended, and the Machine cannot be delegated again: %s", a.Spec.Epoch, refused.Message)
		var res ctrl.Result
		if moving {
			res, err = r.moveMessage(ctx, m, message)
		} else {
			res, err = r.setRecovery(ctx, m, m.Status.Epoch, metav1.Condition{Status: metav1.ConditionFalse, Reason: refused.Reason, Message: message})
		}
		if err != nil || !res.IsZero() {
			return res, err
		}
		return ctrl.Result{RequeueAfter: ineligibleRetry}, nil
	}
	if moving {
		// The next range starts above the epoch that holds its place.
		over := *st
		over.Phase, over.Message = computev1alpha1.MigrationPhaseSwitchingOver, ""
		if unsure := cellSaid(a, runtimev1alpha1.ReasonReleaseUnsure); unsure != nil {
			over.Message = unsure.Message
		}
		c := MigrationProgress(&over)
		if res, err := r.setMigration(ctx, m, &over, &c); err != nil || !res.IsZero() {
			return res, err
		}
		return r.advanceTo(ctx, m, next)
	}
	if _, again := instance.GaveBack(a); again && reason == "" {
		// Central sees room where no host takes m. The next round of the cells waits, as
		// the next epoch does of a Machine that keeps getting lost.
		rel := a.Status.Execution.Release
		return r.recoverPast(ctx, m, Ended{Epoch: m.Status.Epoch, How: fmt.Sprintf("released (%s)", rel.Reason), At: rel.Since}, next, RecoveryAsked(m))
	}
	if reason == "" {
		return r.advanceTo(ctx, m, next)
	}
	lost := reason == runtimev1alpha1.FenceReasonCellLost && !RecoveryAsked(m)
	f, err := r.fencePastCache(ctx, m, a.Spec.Epoch)
	if err != nil && !errors.Is(err, errForeignFence) {
		return ctrl.Result{}, err
	}
	ended := Ended{Epoch: m.Status.Epoch, How: fmt.Sprintf("fenced (%s)", reason), At: metav1.NewTime(r.now()).Rfc3339Copy()}
	if f != nil {
		ended = fencedBy(f)
	}
	return r.recoverPast(ctx, m, ended, next, !lost)
}

// endAssignments ends the delegation of every assignment m still has, and
// lets each go: m is being deleted, or gone. A cell that answers releases it;
// only a Lost one, with its exclusion confirmed, is fenced. It reports
// whether none is left.
func (r *Reconciler) endAssignments(ctx context.Context, m *computev1alpha1.Machine) (bool, endState, error) {
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, insts, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return false, endState{}, fmt.Errorf("listing the assignments of %s: %w", m.Name, err)
	}
	none, shown := true, endState{}
	for i := range insts.Items {
		a := &insts.Items[i]
		if a.Spec.Role != runtimev1alpha1.RoleAssignment || !controllerutil.ContainsFinalizer(a, runtimev1alpha1.FinalizerDelegation) {
			continue
		}
		gone, end, err := r.endAssignment(ctx, m, a)
		if err != nil {
			return false, end, err
		}
		if !gone {
			none, shown = false, end
		}
	}
	return none, shown, nil
}

func (r *Reconciler) endAssignment(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (bool, endState, error) {
	if a.DeletionTimestamp.IsZero() {
		// Its deletion is what tells the cell to stop it.
		if err := r.Delete(ctx, a, client.Preconditions{UID: &a.UID}); err != nil && !stale(err) {
			return false, endState{}, fmt.Errorf("deleting assignment %s: %w", a.Name, err)
		}
		live, err := r.records().Assignment(ctx, client.ObjectKeyFromObject(a), a.UID)
		if err != nil || live == nil {
			return live == nil, endState{}, err
		}
		a = live
	}
	if !instance.DelegationEnding(a) {
		if res, ending, err := r.writeRevoking(ctx, a, ""); err != nil || !ending {
			return false, endState{again: res}, err
		}
	}
	if instance.DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseRevoked {
		if end, err := r.endDelegation(ctx, m, a); err != nil || !end.revoked {
			return false, end, err
		}
	}
	gone, err := r.letAssignmentGo(ctx, m, a)
	return gone, endState{}, err
}

// letAssignmentGo releases what is left of a, which is being deleted and
// whose phase the apiserver shows Revoked: its base grants are deleted and,
// once released, let go of; and once none is left, a is too. Until then a
// stays, as the evidence that they may go. What a's cell says of writes that may be
// missing is on the Volumes of m first.
func (r *Reconciler) letAssignmentGo(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (bool, error) {
	grants, err := r.records().BaseGrants(ctx, a)
	if err != nil {
		return false, err
	}
	for _, g := range grants {
		if err := r.records().LetGo(ctx, g); err != nil {
			return false, err
		}
	}
	if len(grants) > 0 {
		return false, nil
	}
	// Its cell gave the grants back after it had said this.
	live, err := r.records().Assignment(ctx, client.ObjectKeyFromObject(a), a.UID)
	if err != nil || live == nil {
		return live == nil, err
	}
	if err := r.showMissingWrites(ctx, m, live, true); err != nil {
		return false, err
	}
	if err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, a, runtimev1alpha1.FinalizerDelegation); err != nil {
		return false, fmt.Errorf("letting assignment %s go: %w", a.Name, err)
	}
	return true, nil
}

// releaseEnded lets the assignments go that are not of m's epoch, which the instance
// controller deleted: one below it once the epoch after it was applied, and one that was
// prepared for a live migration which came to nothing. The delegation of the source of a
// live migration, or of one that was only prepared, is ended here. held is the end of one
// that waits for an operator's word, if any does. That of a cell with too many addresses is
// an event as well: the Machine may run at its new epoch, and its Recovery is of that one.
func (r *Reconciler) releaseEnded(ctx context.Context, m *computev1alpha1.Machine) (held endState, err error) {
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, insts, client.InNamespace(m.Namespace), index.MachineUID.Is(string(m.UID))); err != nil {
		return held, fmt.Errorf("listing the assignments of %s: %w", m.Name, err)
	}
	for i := range insts.Items {
		if err := r.showMissingWrites(ctx, m, &insts.Items[i], false); err != nil {
			return held, err
		}
	}
	for i := range insts.Items {
		a := &insts.Items[i]
		if a.Spec.Role != runtimev1alpha1.RoleAssignment || a.Spec.Epoch == m.Status.Epoch || a.DeletionTimestamp.IsZero() {
			continue
		}
		live, err := r.records().Assignment(ctx, client.ObjectKeyFromObject(a), a.UID)
		if err != nil {
			return held, err
		}
		if live == nil {
			continue
		}
		_, end, err := r.endAssignment(ctx, m, live)
		if err != nil {
			return held, err
		}
		if end.awaitsOperator() {
			held = end
		}
		if end.many != nil && r.Recorder != nil {
			r.Recorder.Eventf(m, live, corev1.EventTypeWarning, computev1alpha1.ReasonAwaitingOperator, "Fence", "%s", TooManyAddresses(end.many).Message)
		}
	}
	return held, nil
}

// releaseStrays ends, under the Machine name, what no Machine of that name
// answers for: assignments of a Machine that is gone (uid is empty), or of an
// earlier incarnation, and base grants whose assignment is gone, created late
// by a pass that had read it. A Machine that was made under the name since the pass read it
// keeps what it has (isThere). It reports whether an assignment is left.
func (r *Reconciler) releaseStrays(ctx context.Context, machine types.NamespacedName, uid types.UID) (bool, error) {
	ofName := index.Machine.Is(machine.Name)
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, insts, client.InNamespace(machine.Namespace), ofName); err != nil {
		return false, fmt.Errorf("listing assignments: %w", err)
	}
	left := false
	done := sets.New(uid)
	known := sets.New[types.UID]()
	for i := range insts.Items {
		a := &insts.Items[i]
		known.Insert(a.UID)
		if a.Spec.Role != runtimev1alpha1.RoleAssignment || done.Has(a.Spec.MachineRef.UID) {
			continue
		}
		done.Insert(a.Spec.MachineRef.UID)
		gone, there, err := r.isThere(ctx, a.Namespace, a.Spec.MachineRef)
		if err != nil {
			return true, err
		}
		if there {
			continue
		}
		none, _, err := r.endAssignments(ctx, gone)
		if err != nil {
			return true, err
		}
		left = left || !none
	}
	var grants []client.Object
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(machine.Namespace), ofName); err != nil {
		return true, fmt.Errorf("listing network attachments: %w", err)
	}
	for i := range nets.Items {
		if !known.Has(nets.Items[i].Spec.InstanceUID) {
			grants = append(grants, &nets.Items[i])
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(machine.Namespace), ofName); err != nil {
		return true, fmt.Errorf("listing volume attachments: %w", err)
	}
	for i := range vols.Items {
		if !known.Has(vols.Items[i].Spec.InstanceUID) {
			grants = append(grants, &vols.Items[i])
		}
	}
	for _, g := range grants {
		if !instance.IsBaseGrant(g) || !controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerDelegation) {
			continue
		}
		name, of := instance.AssignmentOf(g)
		a, err := r.records().Assignment(ctx, client.ObjectKey{Namespace: g.GetNamespace(), Name: name}, of)
		if err != nil {
			return true, err
		}
		if a != nil {
			continue // the cache lags behind it
		}
		if err := r.records().LetGo(ctx, g); err != nil {
			return true, err
		}
	}
	return left, nil
}
