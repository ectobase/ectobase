// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

const (
	// staleRetry is how soon a Machine is looked at again after a status
	// write found it changed since it was read.
	staleRetry = time.Second
	// foreignRetry is how soon a Machine is looked at again while a Fence of
	// an earlier incarnation of it holds the name of its current epoch's.
	foreignRetry = 5 * time.Second
)

// FinalizerRelease holds a Machine that has a Fence while it is deleted,
// until the broker's hold on every grant its Complete Fences cover is
// released and its Fences are let go (see Reconciler.finalize): once the
// Machine is gone, nothing stands in for a dead cell's release of them. The
// same finalizer holds each Complete Fence (see Reconciler.releaseFence), so
// a Fence deleted before the grants it covers still stands in for that
// release. Both are the lifecycle controller's, named by its group as the
// broker's, computelet's and volumeprovider's finalizers are named by theirs.
// A delegated Machine has it before its first epoch (instance.FinalizerRelease).
const FinalizerRelease = instance.FinalizerRelease

// errForeignFence ends a pass that found the Fence name taken by a Fence that
// is not the one of this Machine's epoch: one of an earlier incarnation of
// the Machine (its garbage collection pending), or one naming another epoch.
var errForeignFence = errors.New("a Fence that is not this Machine's epoch's holds the name")

// errStaleMachine ends a pass that found the Machine changed or gone since it
// was read.
var errStaleMachine = errors.New("the Machine changed since it was read")

// Reconciler recovers Machines whose current epoch has a trigger (recovery
// spec §5). It runs a single worker. Every step is derived from objects, so
// a retry or a second trigger at the same epoch is a no-op.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache: a Fence is derived from what the
	// apiserver shows, and only for the Machine's current epoch.
	// SetupWithManager defaults it to the manager's.
	APIReader client.Reader
	// Recorder records an event on a Machine whose lost host's Fence leaves
	// out addresses another host shares (ReasonSharedHostAddresses), or cannot
	// be made for an earlier epoch (releaseEnded).
	// SetupWithManager defaults it to the manager's; nil records none.
	Recorder events.EventRecorder
	// AdvanceBackoff is the shortest time between two automatic advances of
	// one Machine, MaxAdvanceBackoff the longest; see NextAdvance. Zero means
	// DefaultAdvanceBackoff and DefaultMaxAdvanceBackoff.
	AdvanceBackoff, MaxAdvanceBackoff time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// LeaseNamespace holds the provider Leases, by which a provider runs: a
	// delegated Machine's next epoch needs its providers. Default
	// runtimev1alpha1.DefaultProviderLeaseNamespace.
	LeaseNamespace string

	// NoFitTimeout is how long an attempt waits for room once a scheduler said
	// that nothing takes its target.
	// PrepareTimeout is how long a target may take to get its place, and a live
	// one to report its endpoint too, and MigrationTimeout how long a live
	// attempt may take (migration spec §3.8). RetryDelay is how long a
	// rolled-back attempt waits before the next while its trigger persists.
	// DrainConcurrency is how many Machines of one cell leave a draining host at
	// once. Zero means the Default* values.
	NoFitTimeout, PrepareTimeout, MigrationTimeout, RetryDelay time.Duration
	DrainConcurrency                                           int

	// mu guards drainStarts: the drain attempts this controller started that
	// its cache may not show yet, by Machine UID (see pendingDrains).
	mu          sync.Mutex
	drainStarts map[types.UID]drainStart

	// ineligible says why a Machine cannot be delegated at an epoch
	// (instance.Reconciler.Ineligible).
	ineligible func(context.Context, *computev1alpha1.Machine, int64) (*metav1.Condition, error)
}

// Reconcile drives one Machine at its current epoch N, one step per pass:
//  1. release: drop the broker's hold on the terminating grants of every
//     epoch a Complete Fence covers; a Machine being deleted, and each
//     Complete Fence, is held (FinalizerRelease) until that is done (see
//     releaseFence). A Fence whose Machine is gone, or is an earlier
//     incarnation, is released as one of a Machine being deleted.
//     Before a recovery: release an epoch whose machine terminated while it was
//     off, once the Machine is to be on again (see instance.StartsAnew)
//  2. without a trigger: report Recovered once epoch N runs, or
//     AwaitingOperator while it is placed on a cell after that was Lost, or
//     while hosts of its cell rejected it for want of room and none takes it
//  3. with one (see Decide): fence the epoch, as its host cannot be asked, and
//     wait until every enforcer reported (Fencing); or release it, as its host
//     can (status.release), and wait until that let go of everything
//     (Releasing, see released); then advance the Machine to the next epoch
//     (Advancing), backing off after a recent recovery unless the operator's
//     annotation asks
//
// Migration (migration spec) runs within the same pass, before recovery: an
// attempt in progress is driven (see migrate), a recovery trigger of its source
// rolling it back first; a new attempt starts only while nothing recovers the
// epoch. An offline one ends its epoch by a release too. Once released, an
// epoch only goes forward.
//
// A delegated Machine is handled by reconcileDelegated instead.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &computev1alpha1.Machine{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		held, err := r.releaseOrphans(ctx, req.NamespacedName, "")
		if err != nil {
			return ctrl.Result{}, err
		}
		left, err := r.releaseStrays(ctx, req.NamespacedName, "")
		if err != nil {
			return ctrl.Result{}, err
		}
		if held || left {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, nil
	}
	if _, err := r.releaseOrphans(ctx, req.NamespacedName, m.UID); err != nil {
		return ctrl.Result{}, err
	}
	if _, err := r.releaseStrays(ctx, req.NamespacedName, m.UID); err != nil {
		return ctrl.Result{}, err
	}
	if !m.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, m)
	}
	if m.Status.Epoch == 0 {
		return ctrl.Result{}, nil
	}
	fenced, _, err := r.releaseFenced(ctx, m, false)
	if err != nil {
		return ctrl.Result{}, err
	}
	if fenced {
		// A Fence made before the finalizer was.
		if err := r.holdDeletion(ctx, m); errors.Is(err, errStaleMachine) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		} else if err != nil {
			return ctrl.Result{}, err
		}
	}

	earlier, err := r.releaseEnded(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	res, err := r.reconcileEpoch(ctx, m, earlier)
	if err == nil && earlier.awaitsOperator() && (res.RequeueAfter == 0 || res.RequeueAfter > exclusionRetry) {
		res.RequeueAfter = exclusionRetry // what an operator changes may be no event of m's
	}
	return res, err
}

// reconcileEpoch is Reconcile for m's current epoch, once what is left of others was seen
// to. earlier is what one of them waits for (releaseEnded).
func (r *Reconciler) reconcileEpoch(ctx context.Context, m *computev1alpha1.Machine, earlier endState) (ctrl.Result, error) {
	if instance.Delegated(m) {
		return r.reconcileDelegated(ctx, m, earlier)
	}
	if err := r.showExecution(ctx, m, nil, nil); stale(err) {
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}

	epoch := m.Status.Epoch
	inst, err := r.currentInstance(ctx, m, epoch)
	if err != nil {
		return ctrl.Result{}, err
	}
	if res, err := r.recordReschedule(ctx, m, inst); err != nil || !res.IsZero() {
		return res, err
	}
	fence, err := r.fenceOf(ctx, m, epoch)
	if errors.Is(err, errForeignFence) {
		ctrl.LoggerFrom(ctx).Info("waiting for the removal of a Fence of an earlier incarnation", "fence", FenceName(m, epoch))
		return ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if instance.EpochReleased(m) {
		return r.advanceReleased(ctx, m, inst, fence)
	}
	cellLost, late, err := r.cellLost(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}

	trigger := Trigger(m, inst, fence, cellLost)
	if trigger == "" {
		// Said beside an attempt in progress too, which goes on as far as it can. No
		// new one starts from a lost host.
		held, res, err := r.showHeld(ctx, m, inst)
		if err != nil || !res.IsZero() || held && !computev1alpha1.MigrationActive(m.Status.Migration) {
			return res, err
		}
	}
	if res, handled, err := r.migrate(ctx, m, inst, fence, trigger); handled || err != nil {
		return res, err
	}
	if (trigger == "" && late == "" || trigger == EndingTerminated) && instance.StartsAnew(m, inst) {
		return r.release(ctx, m, computev1alpha1.ReleaseReasonTerminated)
	}
	if trigger == "" {
		if late != "" {
			// Nothing recovers it, and nothing moves it: the operator is told.
			return r.setRecovery(ctx, m, epoch, PlacedOnLostCell(epoch, late))
		}
		if inst != nil && RejectedEverywhere(inst) {
			// Hosts of its cell rejected it for want of room, and none takes
			// it: the operator is told.
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			return r.setRecovery(ctx, m, epoch, NoHostFits(epoch, cellName(inst), c.Message))
		}
		return r.settle(ctx, m, inst)
	}
	action := Decide(trigger)
	if action == ReleaseThenAdvance {
		return r.release(ctx, m, computev1alpha1.MachineReleaseReason(trigger))
	}
	return r.fence(ctx, m, inst, fence, trigger, action)
}

// fence cuts m's epoch off for why, with fence if it has one already, and then does
// what action says: hold the Machine, or advance it. An epoch whose instance is gone is
// fenced and recovered like any other: the Fence names what is to be cut off. inst is its
// instance. If the host of that is lost, the epoch is closed first (closeLost).
func (r *Reconciler) fence(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, fence *runtimev1alpha1.Fence, why Ending, action Action) (ctrl.Result, error) {
	if action == FenceThenAdvance && (why == EndingHostLost || why == EndingManual && inst != nil && HostLost(inst)) {
		return r.closeLost(ctx, m, fence, why)
	}
	if fence == nil {
		var res ctrl.Result
		var err error
		if fence, res, err = r.cutOff(ctx, m, why); fence == nil || err != nil {
			return res, err
		}
	}
	fence, res, err := r.enforced(ctx, m, fence)
	if fence == nil || err != nil {
		return res, err
	}
	if action == FenceThenHold {
		return r.setRecovery(ctx, m, m.Status.Epoch, AwaitingOperator(m.Status.Epoch, why))
	}
	return r.recoverPast(ctx, m, fencedBy(fence), NextEpoch(m), why == EndingManual)
}

// cutOff creates the Fence of m's epoch for why, or returns the one created
// meanwhile; nil with when to look again while it cannot be made.
func (r *Reconciler) cutOff(ctx context.Context, m *computev1alpha1.Machine, why Ending) (*runtimev1alpha1.Fence, ctrl.Result, error) {
	// The Machine is held before its Fence exists: a deletion right after the
	// advance must still release what the Fence covers. One being deleted takes
	// no finalizer, and has had it since before its first epoch.
	if m.DeletionTimestamp.IsZero() {
		if err := r.holdDeletion(ctx, m); errors.Is(err, errStaleMachine) {
			return nil, ctrl.Result{RequeueAfter: staleRetry}, nil
		} else if err != nil {
			return nil, ctrl.Result{}, err
		}
	}
	fence, err := r.createFence(ctx, m, m.Status.Epoch, runtimev1alpha1.FenceReason(why))
	if errors.Is(err, errForeignFence) {
		return nil, ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	if c := heldBack(m, err); c != nil {
		res, err := r.showHeldBack(ctx, m, *c)
		return nil, res, err
	}
	return fence, ctrl.Result{}, err
}

// closeLost ends m's epoch for good, whose host is lost, for why: from then on its copies
// are deleted, so that the host lets go of them once it is back, also while the Fence is
// open. The Fence follows (released), unless the host is back and lets go first. fence is
// the epoch's Fence if there is one already. Otherwise all that may hold it back is asked
// before.
func (r *Reconciler) closeLost(ctx context.Context, m *computev1alpha1.Machine, fence *runtimev1alpha1.Fence, why Ending) (ctrl.Result, error) {
	if fence == nil {
		next, _, err := r.deriveFence(ctx, m, m.Status.Epoch, runtimev1alpha1.FenceReason(why))
		if c := heldBack(m, err); c != nil {
			return r.showHeldBack(ctx, m, *c)
		}
		if next == nil || err != nil {
			return ctrl.Result{}, err
		}
	}
	return r.release(ctx, m, computev1alpha1.ReleaseReasonHostLost)
}

// heldBack is what m shows if err says why the Fence of its epoch cannot be made yet, nil if
// it says something else.
func heldBack(m *computev1alpha1.Machine, err error) *metav1.Condition {
	if held, ok := errors.AsType[*awaitingExclusion](err); ok {
		return ptr.To(AwaitingExclusion(m.Status.Epoch, held.cell, held.loss))
	}
	if held, ok := errors.AsType[*awaitingCell](err); ok {
		return ptr.To(AwaitingCell(m.Status.Epoch, held))
	}
	if held, ok := errors.AsType[*awaitingReturn](err); ok {
		return ptr.To(held.condition(m))
	}
	return nil
}

// showHeldBack shows c, why m's epoch is not cut off yet. What it waits for is an event
// (an operator's word, the cell's, or the host's return), but a provider that says
// something new is none.
func (r *Reconciler) showHeldBack(ctx context.Context, m *computev1alpha1.Machine, c metav1.Condition) (ctrl.Result, error) {
	res, err := r.showEnd(ctx, m, c)
	if err != nil || res.RequeueAfter > 0 {
		return res, err
	}
	return ctrl.Result{RequeueAfter: exclusionRetry}, nil
}

// enforced returns the Fence f of m's epoch once the apiserver shows it
// Complete and enforced by every enforcer it names, and nil until then, having
// shown on m what it waits for, or completed it. An open one also says what was lost
// meanwhile (see grow).
func (r *Reconciler) enforced(ctx context.Context, m *computev1alpha1.Machine, f *runtimev1alpha1.Fence) (*runtimev1alpha1.Fence, ctrl.Result, error) {
	if !Complete(f) {
		if missing, failed := Unenforced(f); len(missing) > 0 || len(failed) > 0 {
			if few, err := r.saysTooLittle(ctx, m, f); err != nil {
				return nil, ctrl.Result{}, err
			} else if !few {
				res, err := r.showEnd(ctx, m, Fencing(f, m.Status.Host))
				return nil, res, err
			}
			_, cut, err := r.deriveFence(ctx, m, f.Spec.Epoch, f.Spec.Reason)
			if err != nil && heldBack(m, err) == nil { // this one is made: what it says stays
				return nil, ctrl.Result{}, err
			}
			if grown, err := r.grow(ctx, f, cut); err != nil || grown {
				return nil, ctrl.Result{}, err // its event brings the next step
			}
			res, err := r.showEnd(ctx, m, Fencing(f, m.Status.Host))
			return nil, res, err
		}
		// Nothing advances without Complete; the Fence's event brings the
		// next step.
		return nil, ctrl.Result{}, r.complete(ctx, f)
	}
	live, holds, err := r.fenceHolds(ctx, m, f)
	if err != nil {
		return nil, ctrl.Result{}, err
	}
	if !holds {
		if live != nil {
			if missing, failed := Unenforced(live); len(missing) > 0 || len(failed) > 0 {
				ctrl.LoggerFrom(ctx).Info("the fence the cache shows Complete is not enforced on the server", "fence", f.Name)
				res, err := r.showEnd(ctx, m, Fencing(live, m.Status.Host))
				return nil, res, err
			}
		}
		// The cache is behind the server; its catching up enqueues m again.
		return nil, ctrl.Result{RequeueAfter: staleRetry}, nil
	}
	return live, ctrl.Result{}, nil
}

const (
	// DefaultAdvanceBackoff is the shortest time between two automatic
	// advances of one Machine, unless configured otherwise.
	DefaultAdvanceBackoff = 10 * time.Second
	// DefaultMaxAdvanceBackoff is the longest, unless configured otherwise.
	DefaultMaxAdvanceBackoff = 5 * time.Minute
)

// NextAdvance is when a Machine that last advanced at advanced may advance
// again, given that the epoch it is to leave ended at ended, and the one before
// at previous: a backoff after advanced of twice the time between the two,
// within [floor, ceiling]. A Machine whose new epochs keep getting lost at once
// thus advances after floor, then twice that, and so on up to ceiling. Ends
// further apart than twice ceiling are not a loop: the backoff starts again at
// floor.
func NextAdvance(advanced, ended, previous time.Time, floor, ceiling time.Duration) time.Time {
	backoff := floor
	if gap := ended.Sub(previous); gap < 2*ceiling {
		backoff = min(max(2*gap, floor), ceiling)
	}
	return advanced.Add(backoff)
}

func (r *Reconciler) backoff() time.Duration {
	if r.AdvanceBackoff > 0 {
		return r.AdvanceBackoff
	}
	return DefaultAdvanceBackoff
}

func (r *Reconciler) maxBackoff() time.Duration {
	if r.MaxAdvanceBackoff > 0 {
		return max(r.MaxAdvanceBackoff, r.backoff())
	}
	return max(DefaultMaxAdvanceBackoff, r.backoff())
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// fenceHolds reads f past the cache and reports whether the apiserver's
// Fence is still f, Complete, of m's epoch, and enforced by every enforcer it
// names. live is the apiserver's Fence, nil when it is gone.
func (r *Reconciler) fenceHolds(ctx context.Context, m *computev1alpha1.Machine, f *runtimev1alpha1.Fence) (*runtimev1alpha1.Fence, bool, error) {
	live := &runtimev1alpha1.Fence{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(f), live); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("reading the fence of epoch %d: %w", f.Spec.Epoch, err)
	}
	if missing, failed := Unenforced(live); len(missing) > 0 || len(failed) > 0 {
		return live, false, nil
	}
	return live, live.UID == f.UID && Complete(live) && fenceOfEpoch(live, m, f.Spec.Epoch), nil
}

// currentInstance returns m's instance of epoch, or nil if there is none of
// this Machine at that epoch. It reads the cache, and past it when the cache
// shows none: an instance made a moment ago must not pass for one that is gone.
// An instance is trusted only when its machine-uid label and its
// spec.machineRef.uid are m's and its spec.epoch is epoch.
func (r *Reconciler) currentInstance(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.MachineInstance, error) {
	key := client.ObjectKey{Namespace: m.Namespace, Name: instance.InstanceName(m, epoch)}
	inst := &runtimev1alpha1.MachineInstance{}
	err := r.Get(ctx, key, inst)
	if apierrors.IsNotFound(err) {
		err = r.APIReader.Get(ctx, key, inst)
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if inst.Labels[runtimev1alpha1.LabelMachineUID] != string(m.UID) || inst.Spec.MachineRef.UID != m.UID || inst.Spec.Epoch != epoch {
		return nil, nil
	}
	return inst, nil
}

// fenceOf returns the Fence of m's epoch from the cache, nil if there is
// none, and errForeignFence if the name is taken by a Fence that is not of
// this Machine (its machineRef UID) and this epoch.
func (r *Reconciler) fenceOf(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.Fence, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: FenceName(m, epoch)}, f); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if !fenceOfEpoch(f, m, epoch) {
		return nil, errForeignFence
	}
	return f, nil
}

// fenceOfEpoch reports whether f is the Fence of m's epoch.
func fenceOfEpoch(f *runtimev1alpha1.Fence, m *computev1alpha1.Machine, epoch int64) bool {
	return f.Spec.MachineRef.UID == m.UID && f.Spec.Epoch == epoch
}

// cellLost reports whether inst is a victim of its cell's loss: placed on a
// ComputeCell (by name and UID: a cell recreated under the name is not
// inst's) that is Lost, and placed before it was (see PlacedBeforeLost). An
// inst placed on a Lost cell after its loss is no victim; it reports that
// cell's name as late.
func (r *Reconciler) cellLost(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (victim bool, late string, err error) {
	c, err := r.cellOf(ctx, inst)
	if err != nil || c == nil || !meta.IsStatusConditionTrue(c.Status.Conditions, computev1alpha1.ConditionLost) {
		return false, "", err
	}
	if PlacedBeforeLost(inst, c) {
		return true, "", nil
	}
	return false, c.Name, nil
}

// cellOf returns the ComputeCell inst is placed on, from the cache: nil
// while inst is unplaced, or its cell is gone (deleted, or recreated under
// its name: another UID).
func (r *Reconciler) cellOf(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (*computev1alpha1.ComputeCell, error) {
	if inst == nil || inst.Spec.CellRef == nil {
		return nil, nil
	}
	c := &computev1alpha1.ComputeCell{}
	if err := r.Get(ctx, client.ObjectKey{Name: inst.Spec.CellRef.Name}, c); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if c.UID != inst.Spec.CellRef.UID {
		return nil, nil
	}
	return c, nil
}

// PlacedBeforeLost reports whether cell is Lost and inst may have been placed
// on it before it was: inst was committed to it (PlacedAt) no later than
// the Lost condition's lastTransitionTime (both have a resolution of a
// second). The comparison needs (1) the placement time on the clock of the
// Lost time: both are the controller-manager's (the scheduler's commit; the
// cell's loss, declared there too); (2) the time of the commit
// (spec.cellRef), not of Scheduled=True, which may come later (an instance
// committed while it showed an earlier Unschedulable); (3) a lower bound for
// instances committed before the commit carried its time: the Scheduled
// condition, else the creation, the apiserver's clock (cell-controllers
// spec §3.4, plan A A1.4). One placed later was placed on a cell already
// Lost: it is no victim of the loss and has nothing there to recover.
// Placement is sticky, so it waits there for the cell's return or the
// operator (see PlacedOnLostCell). Without this, an epoch placed on a Lost
// cell (by a scheduler whose cache had not seen Lost yet) would be fenced
// and advanced at once, and its successor too, without end.
func PlacedBeforeLost(inst *runtimev1alpha1.MachineInstance, cell *computev1alpha1.ComputeCell) bool {
	lost := meta.FindStatusCondition(cell.Status.Conditions, computev1alpha1.ConditionLost)
	if lost == nil || lost.Status != metav1.ConditionTrue {
		return false
	}
	return !PlacedAt(inst).After(lost.LastTransitionTime.Time)
}

// PlacedAt is when inst was committed to its cell (cell-controllers spec
// §3.4): the AnnotationPlacedAt central's scheduler writes with
// spec.cellRef, on the controller manager's clock, which is also the clock
// of the cell's Lost condition. An instance committed before the
// annotation existed falls back to its Scheduled condition's
// lastTransitionTime, and one without that to its creation (a lower bound
// of its placement, the apiserver's clock).
func PlacedAt(inst *runtimev1alpha1.MachineInstance) time.Time {
	if v, ok := inst.Annotations[runtimev1alpha1.AnnotationPlacedAt]; ok {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			return t
		}
	}
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled); c != nil {
		return c.LastTransitionTime.Time
	}
	return inst.CreationTimestamp.Time
}

// createFence creates the Fence of m's epoch, derived from what the apiserver
// shows: the Machine first, whose status.epoch must still be epoch (a Fence
// is never made for an epoch below the current one, whatever the cache
// says), then the instances, then the grants of the epoch, of those below it,
// and of the burned epochs above it the Machine as read shows (see CoversEpoch:
// a migration target a recovery cuts short is fenced with the epoch), terminating ones
// included (they may still be published), and, for a lost host, its own
// addresses and whether it still has to be excluded (hostCut). The host is lost
// for reason HostLost or CellLost, and for Manual when the instance shows its
// host's loss (HostLost) or is on a Lost cell whose exclusion is
// confirmed: the operator's order cuts off a lost host as an automatic recovery
// does. It returns nil, and creates nothing, when
// the Machine moved on or is gone, or when reason is CellLost and the cell is
// not Lost, its exclusion confirmed, as the apiserver shows it, or when it is
// HostLost and no host is lost. A Fence created meanwhile under the name is returned.
func (r *Reconciler) createFence(ctx context.Context, m *computev1alpha1.Machine, epoch int64, reason runtimev1alpha1.FenceReason) (*runtimev1alpha1.Fence, error) {
	fence, cut, err := r.deriveFence(ctx, m, epoch, reason)
	if fence == nil || err != nil {
		return nil, err
	}
	if err := r.Create(ctx, fence, client.FieldOwner(FieldManager)); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("creating the fence of epoch %d: %w", epoch, err)
		}
		existing := &runtimev1alpha1.Fence{}
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(fence), existing); err != nil {
			return nil, client.IgnoreNotFound(err)
		}
		if !fenceOfEpoch(existing, m, epoch) {
			return nil, errForeignFence
		}
		return existing, nil
	}
	r.leftOut(m, fence, cut)
	return fence, nil
}

// deriveFence is the Fence that createFence creates, nil for none, and what it says
// of the hosts.
func (r *Reconciler) deriveFence(ctx context.Context, m *computev1alpha1.Machine, epoch int64, reason runtimev1alpha1.FenceReason) (*runtimev1alpha1.Fence, HostCut, error) {
	live := &computev1alpha1.Machine{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(m), live); err != nil {
		return nil, HostCut{}, client.IgnoreNotFound(err)
	}
	if live.UID != m.UID || live.Status.Epoch != epoch {
		// The cache is behind; catching up enqueues the Machine again.
		return nil, HostCut{}, nil
	}
	// Before the grants: an instance is held until its grants are gone
	// (FinalizerGrants), so the host of every grant listed below is known. A
	// Fence that names a grant's enforcer, but no address of its lost host, waits
	// for an operator, also if the host has let go of the grant meanwhile.
	instances, err := r.allInstances(ctx)
	if err != nil {
		return nil, HostCut{}, err
	}
	ofMachine := client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}
	listed := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.APIReader.List(ctx, listed, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return nil, HostCut{}, fmt.Errorf("listing the network attachments of epoch %d: %w", epoch, err)
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	for i := range listed.Items {
		if e, ok := grantEpoch(&listed.Items[i]); ok && CoversEpoch(live, e) {
			nets.Items = append(nets.Items, listed.Items[i])
		}
	}
	listedVols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.APIReader.List(ctx, listedVols, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return nil, HostCut{}, fmt.Errorf("listing the volume attachments of epoch %d: %w", epoch, err)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	for i := range listedVols.Items {
		if e, ok := grantEpoch(&listedVols.Items[i]); ok && CoversEpoch(live, e) {
			vols.Items = append(vols.Items, listedVols.Items[i])
		}
	}
	// Nothing fences an epoch placed on a Lost cell before the operator
	// confirmed its exclusion for that loss (M2), whatever the trigger.
	excluded, err := r.exclusionHold(ctx, live, epoch, nets.Items, vols.Items)
	if err != nil {
		return nil, HostCut{}, err
	}
	if reason == runtimev1alpha1.FenceReasonCellLost && !excluded.own {
		// The cell the cache shows Lost is not any more (readmitted, or gone):
		// nothing is lost, and nobody confirmed its exclusion, for which the
		// enforcers take a CellLost Fence. The cache's catching up enqueues
		// the Machine.
		return nil, HostCut{}, nil
	}
	if reason == runtimev1alpha1.FenceReasonHostLost && !excluded.all {
		if err := r.uncut(ctx, nets.Items); err != nil {
			return nil, HostCut{}, err
		}
	}
	if reason == runtimev1alpha1.FenceReasonReleaseUnsure {
		// The hosts let go of all of it, or were cut off from it at a live migration's
		// handover. Nobody has to be shut out, and that also holds if one of them is lost since.
		return FenceFor(live, epoch, reason, HostCut{}, nets.Items, vols.Items), HostCut{}, nil
	}
	cut, lost, err := r.hostCut(ctx, live, epoch, reason, excluded, nets.Items, instances)
	if err != nil {
		return nil, HostCut{}, err
	}
	if reason == runtimev1alpha1.FenceReasonHostLost && !lost {
		// The host is back since the cache showed its loss: the cache's catching up
		// enqueues the Machine.
		return nil, HostCut{}, nil
	}
	return FenceFor(live, epoch, reason, cut, nets.Items, vols.Items), cut, nil
}

// leftOut records on m which addresses of the host fence does not name, and
// why.
func (r *Reconciler) leftOut(m *computev1alpha1.Machine, fence *runtimev1alpha1.Fence, cut HostCut) {
	if r.Recorder == nil {
		return
	}
	if len(cut.Shared) > 0 {
		r.Recorder.Eventf(m, fence, corev1.EventTypeWarning, ReasonSharedHostAddresses, "Fence",
			"not fencing host addresses %s of epoch %d: a host that is not lost reports them too", some(cut.Shared), fence.Spec.Epoch)
	}
	if len(cut.Foreign) > 0 {
		r.Recorder.Eventf(m, fence, corev1.EventTypeWarning, ReasonForeignHostAddresses, "Fence",
			"not fencing host addresses %s of epoch %d: they are not in the host ranges of the cell alone", some(cut.Foreign), fence.Spec.Epoch)
	}
}

// some names the first of addresses, and how many there are besides: an event's note has
// at most 1024 bytes, and a longer one is not recorded at all.
func some(addresses []string) string {
	const most = 16
	if n := len(addresses) - most; n > 0 {
		return fmt.Sprintf("%s and %d more", strings.Join(addresses[:most], ", "), n)
	}
	return strings.Join(addresses, ", ")
}

// allInstances are the instances of every Machine, as the apiserver shows them.
func (r *Reconciler) allInstances(ctx context.Context) ([]runtimev1alpha1.MachineInstance, error) {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, instances); err != nil {
		return nil, fmt.Errorf("listing the instances for the host of a Fence: %w", err)
	}
	return instances.Items, nil
}

// hostCut is what the Fence of m's epoch says of the hosts that ran what it covers, as
// instances (allInstances) show them, and whether one is lost. That is each that is on
// a Lost cell whose exclusion the operator confirmed (excluded), and each whose
// instance shows its loss (lostHost), whatever the Fence's reason: a Manual order cuts
// off a lost host as a whole too. Of another epoch it
// covers, a source or target on its way out, one counts only while a grant of it is
// left that no Complete Fence covers: a host that an earlier recovery cut off may be back
// since, with other Machines on it, while its instance is still held.
// Any other is alive, and the Fence says nothing of it.
//
// The Fence is of m alone, and touches no other Machine of the host. An automatic one goes by
// the cell's report that the host is lost. While that cell holds recoveries back
// (RecoveryHeld), the answer is an *awaitingCell, unless the operator had m go ahead or the
// epoch is closed already. So it is while the cell is not Connected, for the epoch that is
// to be closed: the report may be old, and the host back. Nobody would write twice then. The
// VM would be restarted for nothing.
//
// Its addresses are those the lost hosts' central instances state (the broker's
// reflection, status.hostAddresses, kept once the Host is gone), none without
// such an instance, less those that are not the cell's own (OwnAddresses), and
// of the rest less those that another host of the cell shows, which is not lost
// (SharedHostAddresses). In that order: whose an address is does not depend on
// who else states it. An instance is trusted as currentInstance trusts it.
//
// Required is set even if no address is left. That is when it matters: nothing
// else then tells the enforcers that a host may still write. An operator's order sets it
// without a lost host too if nets, the grants that the Fence covers, need it (mayRunOn).
func (r *Reconciler) hostCut(ctx context.Context, m *computev1alpha1.Machine, epoch int64, reason runtimev1alpha1.FenceReason, excluded exclusion,
	nets []runtimev1alpha1.NetworkAttachment, instances []runtimev1alpha1.MachineInstance) (cut HostCut, isLost bool, err error) {
	cut.CellLost = excluded.all
	left, err := epochsLeft(ctx, r.APIReader, m)
	if err != nil {
		return cut, false, err
	}
	cells := &computev1alpha1.ComputeCellList{}
	if err := r.APIReader.List(ctx, cells); err != nil {
		return cut, false, fmt.Errorf("listing the cells of epoch %d's hosts: %w", epoch, err)
	}
	var stating []*runtimev1alpha1.MachineInstance // the lost ones that state addresses
	awaits := &awaitingCell{}
	closed := instance.EpochReleased(m)
	for i := range instances {
		inst := &instances[i]
		if inst.Namespace != m.Namespace || inst.Labels[runtimev1alpha1.LabelMachineUID] != string(m.UID) || inst.Spec.MachineRef.UID != m.UID {
			continue
		}
		own := inst.Spec.Epoch == epoch
		if !own && (inst.Spec.Role == runtimev1alpha1.RoleAssignment || !CoversEpoch(m, inst.Spec.Epoch) || !left.Has(inst.Spec.Epoch)) {
			continue
		}
		on := ptr.Deref(inst.Spec.CellRef, runtimev1alpha1.CellObjectReference{})
		if !excluded.cells.Has(on.UID) { // else the operator vouches for all of the cell: nobody there is asked
			cell := cellIn(cells.Items, on.UID)
			if lostHost(inst, cell) == nil && !HostLost(inst) {
				continue
			}
			cut.Required = true
			if inst.Spec.Role != runtimev1alpha1.RoleAssignment && reason != runtimev1alpha1.FenceReasonManual && !RecoveryAsked(m) && (!own || !closed) {
				held := RecoveryHeld(inst)
				switch {
				case held != nil && (!own || !GoAhead(m, inst)):
					awaits.why = append(awaits.why, fmt.Sprintf("cell %s to recover from the loss of its host (%s)", on.Name, held.Message))
				case own && !connected(cell):
					awaits.why = append(awaits.why, fmt.Sprintf("cell %s to be connected, as the host that it reported lost may be back", on.Name))
				}
			}
		}
		isLost = true
		if len(inst.Status.HostAddresses) > 0 && inst.Spec.CellRef != nil {
			stating = append(stating, inst)
		}
	}
	if len(awaits.why) > 0 {
		return cut, true, awaits
	}
	if reason == runtimev1alpha1.FenceReasonManual && !cut.Required && !cut.CellLost {
		// The operator vouched for the cells that are excluded.
		nets = slices.DeleteFunc(slices.Clone(nets), func(na runtimev1alpha1.NetworkAttachment) bool {
			return na.Spec.CellRef != nil && excluded.cells.Has(na.Spec.CellRef.UID)
		})
		if cut.Required, err = r.mayRunOn(ctx, nets); err != nil {
			return cut, isLost, err
		}
	}
	named, shared, foreign := sets.New[string](), sets.New[string](), sets.New[string]()
	for _, inst := range stating {
		own, others := OwnAddresses(inst.Status.HostAddresses, inst.Spec.CellRef.UID, cells.Items)
		foreign.Insert(others...)
		if len(own) == 0 {
			continue
		}
		cell := cellIn(cells.Items, inst.Spec.CellRef.UID)
		cellLost := cell != nil && meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost)
		too := SharedHostAddresses(own, inst, instances, cellLost)
		shared.Insert(too...)
		named.Insert(own...)
	}
	cut.Shared, cut.Foreign = sorted(shared), sorted(foreign)
	cut.Addresses = sorted(named.Difference(shared))
	return cut, isLost, nil
}

// cellIn is the one of cells with uid, nil if there is none.
func cellIn(cells []computev1alpha1.ComputeCell, uid types.UID) *computev1alpha1.ComputeCell {
	if i := slices.IndexFunc(cells, func(c computev1alpha1.ComputeCell) bool { return c.UID == uid }); i >= 0 {
		return &cells[i]
	}
	return nil
}

// connected reports whether cell answers now. One that is gone does not.
func connected(cell *computev1alpha1.ComputeCell) bool {
	return cell != nil && meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionConnected)
}

// sorted is what set holds, nil for nothing.
func sorted(set sets.Set[string]) []string {
	if set.Len() == 0 {
		return nil
	}
	return sets.List(set)
}

// complete marks f Complete, guarded by its UID: every enforcer it requires
// reported Enforced. It holds f with FinalizerRelease first, so no Complete
// Fence goes before what it covers is released (see releaseFence). A Fence
// gone, or replaced under its name, is done: the replacement is evaluated in
// a pass of its own. A Fence being deleted, which can no longer be held, is
// not completed: once it is gone, the epoch is fenced anew.
func (r *Reconciler) complete(ctx context.Context, f *runtimev1alpha1.Fence) error {
	if held, err := r.holdFence(ctx, f); err != nil || !held {
		return err
	}
	obj := runtimeac.Fence(f.Name, f.Namespace).
		WithUID(f.UID).
		WithStatus(runtimeac.FenceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionComplete).
			WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonEnforced).
			WithMessage("every enforcer enforced the fence").
			WithObservedGeneration(f.Generation).
			WithLastTransitionTime(metav1.Now())))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil &&
		!applyutil.IsGone(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("completing the fence %s: %w", f.Name, err)
	}
	return nil
}

// settle reports Recovered once the Machine's current epoch runs as its
// power asks, if a recovery was reported before and is not Recovered yet. While the cell of
// a delegated one says that the backends have not cut its lost host off, what it says of
// the VM is old, and the Machine shows the cell's word instead. What the VM may have lost in
// its cell is shown in any case, as nobody else tells its user.
func (r *Reconciler) settle(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
	if lost := cellSaid(inst, runtimev1alpha1.ReasonReleaseUnsure, runtimev1alpha1.ReasonMemoryDropped); lost != nil && Reached(inst) {
		now := Recovered(m.Status.Epoch)
		now.Message = fmt.Sprintf("in cell %s: %s", cellName(inst), lost.Message)
		if c != nil && c.Status == now.Status && c.Message == now.Message {
			return ctrl.Result{}, nil
		}
		res, err := r.setRecovery(ctx, m, m.Status.Epoch, now)
		if err == nil && res.IsZero() && r.Recorder != nil {
			r.Recorder.Eventf(m, inst, corev1.EventTypeWarning, ReasonStartedAnew, "Recover", "%s", now.Message)
		}
		return res, err
	}
	if c == nil || c.Status == metav1.ConditionTrue {
		return ctrl.Result{}, nil
	}
	if fencing := localRecovery(inst, runtimev1alpha1.ReasonWaitingForFence); fencing != nil {
		return r.setRecovery(ctx, m, m.Status.Epoch, metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonFencing,
			Message: fmt.Sprintf("in cell %s: %s", cellName(inst), fencing.Message)})
	}
	if !Reached(inst) {
		return ctrl.Result{}, nil
	}
	now := Recovered(m.Status.Epoch)
	unsure, err := r.startedUnsure(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	if unsure {
		now.Message += "; " + CutOffMessage("")
	}
	return r.setRecovery(ctx, m, m.Status.Epoch, now)
}

// startedUnsure reports whether m's last recovery followed an epoch whose host did not
// know whether every write arrived. The Fence of that stays as long as m.
func (r *Reconciler) startedUnsure(ctx context.Context, m *computev1alpha1.Machine) (bool, error) {
	last := m.Status.LastRecovery
	if last == nil {
		return false, nil
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return false, fmt.Errorf("listing the Fences of %s: %w", m.Name, err)
	}
	return slices.ContainsFunc(fences.Items, func(f runtimev1alpha1.Fence) bool {
		return f.Spec.Reason == runtimev1alpha1.FenceReasonReleaseUnsure && f.Spec.Epoch < m.Status.Epoch && f.CreationTimestamp.Equal(&last.EndedAt)
	}), nil
}

// showHeld shows on m that the cell of its epoch's instance inst recovers nobody from
// its lost host now (RecoveryHeld), and reports whether that is so. On the operator's
// word it is recovered all the same (GoAhead). A Machine whose network cannot cut off that host waits
// for its return instead, and says so (see hostfencing.go). Once it is not so any more,
// and the machine runs, the word goes.
func (r *Reconciler) showHeld(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (bool, ctrl.Result, error) {
	if back := localRecovery(inst, runtimev1alpha1.ReasonHostFencingUnavailable); back != nil {
		res, err := r.setRecovery(ctx, m, m.Status.Epoch, metav1.Condition{Status: metav1.ConditionFalse,
			Reason: computev1alpha1.ReasonHostFencingUnavailable, Message: back.Message})
		return true, res, err
	}
	if held := RecoveryHeld(inst); held != nil {
		c := HostsLost(m, held.Message)
		err := r.cutsOff(ctx, m, inst)
		if back, ok := errors.AsType[*awaitingReturn](err); ok {
			// It waits for the host in any case, also with a go-ahead.
			res, err := r.setRecovery(ctx, m, m.Status.Epoch, back.condition(m))
			return true, res, err
		} else if err != nil {
			return true, ctrl.Result{}, err
		}
		res, err := r.setRecovery(ctx, m, m.Status.Epoch, c)
		return true, res, err
	}
	if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery); c == nil ||
		c.Reason != computev1alpha1.ReasonHostsLost && c.Reason != computev1alpha1.ReasonHostFencingUnavailable {
		return false, ctrl.Result{}, nil
	}
	res, err := r.settle(ctx, m, inst)
	return false, res, err
}

// setRecovery writes the lifecycle controller's Machine status: epoch and
// the Recovery condition c (see RecoveryStatus). A Machine changed or gone
// since it was read is looked at again shortly: an epoch computed from that
// read must not land.
func (r *Reconciler) setRecovery(ctx context.Context, m *computev1alpha1.Machine, epoch int64, c metav1.Condition) (ctrl.Result, error) {
	obj := RecoveryStatus(m, epoch, c, metav1.Now())
	if obj == nil {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || applyutil.IsGone(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("writing the recovery status of %s: %w", m.Name, err)
	}
	return ctrl.Result{}, nil
}

// releaseFenced drops the broker's finalizer from m's grants that are being
// deleted and that a Complete Fence of m covers (recovery spec §5, step 4;
// see Covers). The Fence stands in for the cell's confirmation that it let
// them go, which a dead cell or host can never give; the volumeprovider then
// unpublishes the fenced holders, which ERI allows. This is how the Volumes
// a dead cell locked are released. A grant of a fenced epoch the Fence does
// not list (created after the Fence was derived) keeps the broker's hold
// until its cell lets it go.
//
// While m is being deleted (deleting), it also deletes the covered grants
// the broker still holds that nobody deleted yet: the instance controller
// prunes no epoch of a Machine being deleted, and the garbage collector
// deletes them only once m is gone, when nothing would release them.
//
// Each Fence is held or let go as releaseFence decides. It reports whether m
// has a Fence at all (fenced), and whether a Fence of m, or a grant one
// covers, still holds back m's deletion after this pass (held).
func (r *Reconciler) releaseFenced(ctx context.Context, m *computev1alpha1.Machine, deleting bool) (fenced, held bool, err error) {
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return false, false, fmt.Errorf("listing fences: %w", err)
	}
	for i := range fences.Items {
		f := &fences.Items[i]
		if f.Spec.MachineRef.UID != m.UID {
			continue
		}
		fenced = true
		h, err := r.releaseFence(ctx, m, f, deleting)
		held = held || h
		if err != nil {
			return fenced, held, err
		}
	}
	return fenced, held, nil
}

// releaseOrphans releases what the Fences under the Machine name hold that
// belong to no Machine of that name any more: the Machine is gone (uid is
// empty), or it is a later incarnation with uid. Only a Fence that carries
// FinalizerRelease is looked at; it is handled as one of a Machine being
// deleted. Normally there is none: a Machine is let go only once its Fences
// are (see finalize). It reports whether such a Fence is still held.
func (r *Reconciler) releaseOrphans(ctx context.Context, machine types.NamespacedName, uid types.UID) (bool, error) {
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(machine.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachine: machine.Name}); err != nil {
		return false, fmt.Errorf("listing fences: %w", err)
	}
	held := false
	for i := range fences.Items {
		f := &fences.Items[i]
		if f.Spec.MachineRef.UID == uid || !controllerutil.ContainsFinalizer(f, FinalizerRelease) {
			continue
		}
		gone := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{
			Namespace: f.Namespace, Name: f.Spec.MachineRef.Name, UID: f.Spec.MachineRef.UID,
		}}
		h, err := r.releaseFence(ctx, gone, f, true)
		held = held || h
		if err != nil {
			return held, err
		}
	}
	return held, nil
}

// releaseFence releases what the Fence f of m covers, and holds f with
// FinalizerRelease or lets it go:
//   - a Fence that is not Complete covers nothing; a hold put on it just
//     before its completion is let go once it, or m, is being deleted
//   - the broker's hold is dropped from every covered grant being deleted;
//     while m is being deleted, the covered grants it still holds are
//     deleted too
//   - while f or m is being deleted, f is let go once the apiserver shows no
//     covered grant the broker holds: a Fence deleted first (a namespace's
//     deletion, the garbage collector's foreground deletion of m, a stray
//     delete) still stands in for the dead cell's release
//   - otherwise f is held, until m moved past its epoch and the apiserver
//     shows no covered grant left: an ordinary recovery leaves the Fence for
//     audit, unheld
//
// The Fence of a delegation is held from its create, and stays, whoever
// deletes it, while its assignment is not Revoked yet (see endsDelegation).
//
// It reports whether f, or a grant it covers, still holds back m's deletion.
func (r *Reconciler) releaseFence(ctx context.Context, m *computev1alpha1.Machine, f *runtimev1alpha1.Fence, deleting bool) (bool, error) {
	going := deleting || !f.DeletionTimestamp.IsZero()
	if ends, err := r.endsDelegation(ctx, f); err != nil {
		return true, err
	} else if ends && going {
		// The assignment goes by it until it is Revoked. From then on what it
		// covers is released, and it is let go, as below.
		return true, nil
	}
	if !Complete(f) {
		if going {
			return r.letFenceGo(ctx, f)
		}
		return false, nil
	}
	grants, err := r.coveredGrants(ctx, r.Client, m, f)
	if err != nil {
		return true, err
	}
	held := false
	for _, g := range grants {
		if !controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerBroker) {
			continue
		}
		if g.GetDeletionTimestamp().IsZero() {
			held = true
			if !deleting {
				continue
			}
			uid := g.GetUID()
			if err := r.Delete(ctx, g, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return true, fmt.Errorf("deleting %s of a deleted Machine: %w", g.GetName(), err)
			}
			// Its deletion's event brings the release.
			continue
		}
		if err := r.dropBrokerHold(ctx, g); err != nil {
			return true, err
		}
	}

	done := false
	switch {
	case held:
	case going:
		done, err = r.coverageReleased(ctx, m, f, false)
	case m.Status.Epoch > f.Spec.Epoch && len(grants) == 0:
		done, err = r.coverageReleased(ctx, m, f, true)
	}
	if err != nil {
		return true, err
	}
	if done {
		return r.letFenceGo(ctx, f)
	}
	if going {
		return true, nil
	}
	_, err = r.holdFence(ctx, f)
	return held, err
}

// coverageReleased reports whether the apiserver shows no grant f covers
// that the broker holds; with gone, no grant f covers at all. A Fence's hold
// goes only on what the apiserver shows: a grant the cache has not seen yet
// may be one it covers.
func (r *Reconciler) coverageReleased(ctx context.Context, m *computev1alpha1.Machine, f *runtimev1alpha1.Fence, gone bool) (bool, error) {
	grants, err := r.coveredGrants(ctx, r.APIReader, m, f)
	if err != nil {
		return false, err
	}
	for _, g := range grants {
		if gone || controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerBroker) {
			return false, nil
		}
	}
	return true, nil
}

// holdFence puts FinalizerRelease on f, unless it is there: an apply under
// the lifecycle controller's field manager, guarded by f's UID. It reports
// whether f is held. A Fence gone, replaced, or being deleted (the apiserver
// refuses a new finalizer on it) is not.
func (r *Reconciler) holdFence(ctx context.Context, f *runtimev1alpha1.Fence) (bool, error) {
	if controllerutil.ContainsFinalizer(f, FinalizerRelease) {
		return true, nil
	}
	if !f.DeletionTimestamp.IsZero() {
		return false, nil
	}
	obj := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithFinalizers(FinalizerRelease)
	if err := r.Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if applyutil.IsGone(err) || refusedFinalizer(err) {
			return false, nil
		}
		return false, fmt.Errorf("holding the fence %s: %w", f.Name, err)
	}
	controllerutil.AddFinalizer(f, FinalizerRelease)
	return true, nil
}

// letFenceGo removes FinalizerRelease from f (see applyutil.DropFinalizer),
// guarded by the resourceVersion f was read at: the decision to let f go was
// taken on that f. The cache may show f incomplete while the apiserver has
// it Complete already, covering grants the broker still holds; letting that
// Fence go would leave nothing to release them. A Fence changed since it was
// read is not let go: it reports f still held, and the next pass decides on
// what it shows then.
func (r *Reconciler) letFenceGo(ctx context.Context, f *runtimev1alpha1.Fence) (bool, error) {
	if !controllerutil.ContainsFinalizer(f, FinalizerRelease) {
		return false, nil
	}
	err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, f, FinalizerRelease, applyutil.IfUnchanged())
	if errors.Is(err, applyutil.ErrChanged) {
		ctrl.LoggerFrom(ctx).Info("keeping a fence the cache shows stale", "fence", f.Name)
		return true, nil
	}
	if err != nil {
		return true, fmt.Errorf("letting the fence %s go: %w", f.Name, err)
	}
	return false, nil
}

// refusedFinalizer reports whether err is the apiserver refusing a new
// finalizer on an object being deleted: 422 on metadata.finalizers.
func refusedFinalizer(err error) bool {
	var status apierrors.APIStatus
	if !apierrors.IsInvalid(err) || !errors.As(err, &status) || status.Status().Details == nil {
		return false
	}
	for _, c := range status.Status().Details.Causes {
		if c.Field == "metadata.finalizers" {
			return true
		}
	}
	return false
}

// coveredGrants returns m's grants that f covers (see Covers), as reader
// lists them, of whichever epoch.
func (r *Reconciler) coveredGrants(ctx context.Context, reader client.Reader, m *computev1alpha1.Machine, f *runtimev1alpha1.Fence) ([]client.Object, error) {
	grants, err := listGrants(ctx, reader, m)
	return slices.DeleteFunc(grants, func(g client.Object) bool { return !Covers(f, g) }), err
}

// listGrants lists the grants of m, of every epoch, as reader shows them.
func listGrants(ctx context.Context, reader client.Reader, m *computev1alpha1.Machine) ([]client.Object, error) {
	ofMachine := client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}
	var grants []client.Object
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := reader.List(ctx, nets, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return nil, fmt.Errorf("listing network attachments: %w", err)
	}
	for i := range nets.Items {
		grants = append(grants, &nets.Items[i])
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := reader.List(ctx, vols, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return nil, fmt.Errorf("listing volume attachments: %w", err)
	}
	for i := range vols.Items {
		grants = append(grants, &vols.Items[i])
	}
	return grants, nil
}

// holdDeletion puts FinalizerRelease on m, unless it is there: an apply
// under the lifecycle controller's field manager, guarded by m's UID and the
// resourceVersion it was read at. It records on m what it wrote, so the pass
// goes on from the Machine it read: its status write is guarded by the
// resourceVersion this apply answered with. A Machine changed or gone since
// it was read ends the pass with errStaleMachine.
func (r *Reconciler) holdDeletion(ctx context.Context, m *computev1alpha1.Machine) error {
	if controllerutil.ContainsFinalizer(m, FinalizerRelease) {
		return nil
	}
	obj := computeac.Machine(m.Name, m.Namespace).
		WithUID(m.UID).
		WithResourceVersion(m.ResourceVersion).
		WithFinalizers(FinalizerRelease)
	if err := r.Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || applyutil.IsGone(err) {
			return errStaleMachine
		}
		return fmt.Errorf("holding the deletion of %s: %w", m.Name, err)
	}
	controllerutil.AddFinalizer(m, FinalizerRelease)
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	return nil
}

// finalize ends the epoch of m, which is being deleted, and lets m go once
// nothing is left that its hosts hold: it waits for the guest to stop (see
// stopping), releases the epoch, unless it is released already, and waits as for any other release (see released), so a
// Machine deleted while its host is lost has it fenced, by the loss or by the
// operator's annotation, whatever its class says. Then it waits until nothing
// its Complete Fences cover still holds the broker's finalizer, and lets the
// Fences go (see releaseFenced). Last it removes FinalizerRelease, and only that
// entry (see applyutil.DropFinalizer): a foreground or orphaning deletion keeps
// its foregroundDeletion or orphan finalizer. The Fences are released even when
// m no longer carries FinalizerRelease.
//
// A delegated Machine is held until every one of its delegations is Revoked
// and released: nothing ends one after it is gone but releaseStrays.
func (r *Reconciler) finalize(ctx context.Context, m *computev1alpha1.Machine) (ctrl.Result, error) {
	none, end := true, endState{}
	if m.Status.DelegatedUpToEpoch > 0 { // ever delegated
		var err error
		if none, end, err = r.endAssignments(ctx, m); err != nil {
			return ctrl.Result{}, err
		}
	}
	over, res, err := r.endLast(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	_, held, err := r.releaseFenced(ctx, m, true)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !none {
		res, err := r.showEnding(ctx, m, end)
		if err == nil && res.IsZero() && held {
			res.RequeueAfter = staleRetry
		}
		return res, err
	}
	if !over {
		if res.IsZero() && held {
			res.RequeueAfter = staleRetry
		}
		return res, nil
	}
	if held {
		ctrl.LoggerFrom(ctx).Info("waiting for the release of the fenced grants before the Machine goes")
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	}
	if !controllerutil.ContainsFinalizer(m, FinalizerRelease) {
		return ctrl.Result{}, nil
	}
	if err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, m, FinalizerRelease); err != nil {
		return ctrl.Result{}, fmt.Errorf("letting %s go: %w", m.Name, err)
	}
	return ctrl.Result{}, nil
}

// endLast ends the epoch of m, which is being deleted, and reports whether it is
// over. A delegated epoch ends with its assignment, and a Machine without one
// has nothing.
//
// A fenced epoch may have a grant that its Fence does not cover (see Covers), and
// nobody would end that once m is gone. m then goes on to its next epoch, at which
// nothing is granted: that one waits for what is left, as any release does, and a
// Fence of its own covers it.
func (r *Reconciler) endLast(ctx context.Context, m *computev1alpha1.Machine) (bool, ctrl.Result, error) {
	if m.Status.Epoch == 0 || instance.Delegated(m) || !controllerutil.ContainsFinalizer(m, FinalizerRelease) {
		return true, ctrl.Result{}, nil
	}
	if !instance.EpochReleased(m) {
		if res, stopping, err := r.stopping(ctx, m); stopping || err != nil {
			return false, res, err
		}
		// The release's own event brings the next step.
		res, err := r.release(ctx, m, computev1alpha1.ReleaseReasonDeleted)
		return false, res, err
	}
	fence, err := r.fenceOf(ctx, m, m.Status.Epoch)
	if errors.Is(err, errForeignFence) {
		return false, ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	if err != nil {
		return false, ctrl.Result{}, err
	}
	_, over, res, err := r.released(ctx, m, fence)
	if err != nil || !over {
		return false, res, err
	}
	if waits, _, err := r.instanceLeft(ctx, m); err != nil {
		return false, res, err
	} else if waits != "" {
		res, err := r.showEnd(ctx, m, Releasing(m.Status.Epoch, m.Status.Release.Reason, waits))
		return false, res, err
	}
	left, err := epochsLeft(ctx, r.APIReader, m)
	if err != nil || len(left) == 0 {
		return err == nil, res, err
	}
	res, err = r.advanceTo(ctx, m, NextEpoch(m))
	return false, res, err
}

// stopping reports whether m, which is being deleted, waits for its guest to
// stop (see instance.Stops), and shows that on m. The volumes outlive m, so a
// guest gets to write what it holds in memory. It is the wait of an offline
// migration, but one that a loss ends: once the host or the cell is lost, the
// epoch is fenced already, or the operator orders the recovery, nobody stops the
// guest, and the release has the epoch cut off (see lossOf).
func (r *Reconciler) stopping(ctx context.Context, m *computev1alpha1.Machine) (ctrl.Result, bool, error) {
	inst, err := r.currentInstance(ctx, m, m.Status.Epoch)
	if err != nil || !instance.Stops(m, inst) || RecoveryAsked(m) || HostLossRequested(inst) {
		return ctrl.Result{}, false, err
	}
	if fence, err := r.fenceOf(ctx, m, m.Status.Epoch); fence != nil || (err != nil && !errors.Is(err, errForeignFence)) {
		return ctrl.Result{}, false, err
	}
	if lost, _, err := r.cellLost(ctx, inst); err != nil || lost {
		return ctrl.Result{}, false, err
	}
	// The instance's report enqueues m.
	res, err := r.setRecovery(ctx, m, m.Status.Epoch, Stopping(m.Status.Epoch, inst.Status.Host))
	return res, true, err
}

// dropBrokerHold drops the broker's finalizer from a grant being deleted,
// standing in for the broker (see applyutil.DropFinalizer): only that entry
// goes, whichever field manager put it there.
func (r *Reconciler) dropBrokerHold(ctx context.Context, grant client.Object) error {
	if grant.GetDeletionTimestamp().IsZero() || !controllerutil.ContainsFinalizer(grant, runtimev1alpha1.FinalizerBroker) {
		return nil
	}
	if err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, grant, runtimev1alpha1.FinalizerBroker); err != nil {
		return fmt.Errorf("releasing the broker's hold on %s: %w", grant.GetName(), err)
	}
	return nil
}

// SetupWithManager registers the Machine reconciler with a single worker.
// Instances, Fences and grants map to their Machine by its name label; a
// ComputeCell maps to the Machines with an instance placed on it.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder(FieldManager)
	}
	r.ineligible = (&instance.Reconciler{Client: r.Client, APIReader: r.APIReader, LeaseNamespace: r.LeaseNamespace}).Ineligible
	toMachine := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		name := obj.GetLabels()[runtimev1alpha1.LabelMachine]
		if name == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
	})
	cellToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		instances := &runtimev1alpha1.MachineInstanceList{}
		if err := r.List(ctx, instances); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range instances.Items {
			inst := &instances.Items[i]
			name := inst.Labels[runtimev1alpha1.LabelMachine]
			if inst.Spec.CellRef == nil || inst.Spec.CellRef.UID != obj.GetUID() || name == "" {
				continue
			}
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: inst.Namespace, Name: name}})
		}
		return reqs
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("lifecycle").
		For(&computev1alpha1.Machine{}).
		Watches(&runtimev1alpha1.MachineInstance{}, toMachine).
		Watches(&runtimev1alpha1.Fence{}, toMachine).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toMachine).
		Watches(&runtimev1alpha1.VolumeAttachment{}, toMachine).
		Watches(&computev1alpha1.ComputeCell{}, cellToMachines, builder.WithPredicates(lostChanged())).
		WithOptions(controllerOptions()).
		Complete(r)
}

// controllerOptions are the Machine reconciler's controller options: one worker, so
// two passes never decide about one Machine, or two Machines' Fences, at
// once (recovery spec §5), and none starts a drain's move while another counts them
// (drainBusy).
func controllerOptions() controller.Options {
	return controller.Options{MaxConcurrentReconciles: 1}
}

// lostChanged lets through only the ComputeCell events that can change a
// trigger: a cell seen Lost for the first time (a new cell, or the initial
// list after a restart), an update that changed its Lost condition, its
// status or its lastTransitionTime, a change of the operator's
// exclusion confirmation (AnnotationExclusionConfirmed), and one of the hosts it lists
// as lost: central learns of an assignment's host only there (lostHost). So does a
// cell that connects or disconnects: an offline move gives up a place in a cell that
// is away (TargetAway), and a lost host is acted on once its cell is connected
// (hostCut), which may follow on a time when nobody knew. And so does one that becomes
// Trusted: Machines wait to leave it live (SourceNotTrusted). Health and capacity reports, the bulk
// of a cell's updates, enqueue nothing. A cell deleted triggers nothing.
func lostChanged() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			c := lostOf(e.Object)
			return c != nil && c.Status == metav1.ConditionTrue
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			// The operator's confirmation of a loss's exclusion releases the
			// Machines held for it.
			if e.ObjectOld.GetAnnotations()[computev1alpha1.AnnotationExclusionConfirmed] !=
				e.ObjectNew.GetAnnotations()[computev1alpha1.AnnotationExclusionConfirmed] {
				return true
			}
			if !slices.Equal(lostHostsOf(e.ObjectOld), lostHostsOf(e.ObjectNew)) {
				return true
			}
			if disconnected(e.ObjectOld) != disconnected(e.ObjectNew) || isConnected(e.ObjectOld) != isConnected(e.ObjectNew) ||
				notTrusted(e.ObjectOld) != notTrusted(e.ObjectNew) {
				return true
			}
			old, cur := lostOf(e.ObjectOld), lostOf(e.ObjectNew)
			if old == nil || cur == nil {
				return old != cur
			}
			return old.Status != cur.Status || !old.LastTransitionTime.Equal(&cur.LastTransitionTime)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// lostHostsOf are the hosts that obj lists as lost if it is a ComputeCell.
func lostHostsOf(obj client.Object) []runtimev1alpha1.HostReference {
	c, ok := obj.(*computev1alpha1.ComputeCell)
	if !ok {
		return nil
	}
	var lost []runtimev1alpha1.HostReference
	for _, h := range c.Status.Hosts {
		if h.Lost {
			lost = append(lost, runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID, Generation: h.Generation})
		}
	}
	return lost
}

// disconnected reports whether obj is a ComputeCell that central cannot reach.
func disconnected(obj client.Object) bool {
	c, ok := obj.(*computev1alpha1.ComputeCell)
	return ok && TargetAway(c) != ""
}

// isConnected reports whether obj is a ComputeCell that is connected.
func isConnected(obj client.Object) bool {
	c, ok := obj.(*computev1alpha1.ComputeCell)
	return ok && connected(c)
}

// notTrusted is SourceNotTrusted of obj if it is a ComputeCell.
func notTrusted(obj client.Object) string {
	c, _ := obj.(*computev1alpha1.ComputeCell)
	return SourceNotTrusted(c)
}

// lostOf returns obj's Lost condition if obj is a ComputeCell that has one.
func lostOf(obj client.Object) *metav1.Condition {
	c, ok := obj.(*computev1alpha1.ComputeCell)
	if !ok {
		return nil
	}
	return meta.FindStatusCondition(c.Status.Conditions, computev1alpha1.ConditionLost)
}
