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
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/index"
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

	// mu guards what follows, by Machine UID. drainStarts are the drain attempts this
	// controller started that its cache may not show yet (see pendingDrains), and
	// drainAsks the Machines that waited for their turn when it last looked at them (see
	// lookedBefore).
	mu                     sync.Mutex
	drainStarts, drainAsks map[types.UID]drainStart

	// ineligible says why a Machine cannot be delegated at an epoch
	// (instance.Reconciler.Ineligible).
	ineligible func(context.Context, *computev1alpha1.Machine, int64) (*metav1.Condition, error)
}

// Reconcile drives one Machine, one step per pass:
//  1. release: drop the broker's hold on the terminating grants that a Complete Fence
//     covers; a Machine being deleted, and each Complete Fence, is held (FinalizerRelease)
//     until that is done (see releaseFence). A Fence whose Machine is gone, or is an earlier
//     incarnation, is released as one of a Machine being deleted.
//  2. end the delegations that are not the Machine's epoch's any more (releaseEnded)
//  3. drive the one that is (reconcileDelegated): a planned move, the end of its range, and
//     the next range
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.ineligible == nil { // there is one worker (controllerOptions)
		r.ineligible = (&instance.Reconciler{Client: r.Client, APIReader: r.APIReader, LeaseNamespace: r.LeaseNamespace}).Ineligible
	}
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
	r.asksNoMore(m.UID) // unless this pass finds that it does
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
	if _, err := r.releaseFenced(ctx, m, false); err != nil {
		return ctrl.Result{}, err
	}

	earlier, err := r.releaseEnded(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	res, err := r.reconcileDelegated(ctx, m, earlier)
	if err == nil && earlier.awaitsOperator() && (res.RequeueAfter == 0 || res.RequeueAfter > exclusionRetry) {
		res.RequeueAfter = exclusionRetry // what an operator changes may be no event of m's
	}
	return res, err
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

// hostCut is what the Fence that ends the delegation of m's assignment a says of the host
// that the cell reported the Machine on last. Its cell is not Lost: cellCut says of all its
// hosts what is to be said of a Lost one's. nets are a's network grants.
//
// If that host is lost (lostHost, RecoveryHeld), the Fence cuts it off as a whole, whatever
// the reason: an operator's order too. If it is alive, the Fence says nothing of it. The
// Fence is of one Machine, and touches no other of the host.
//
// Its addresses are those that a states (status.hostAddresses, kept once the Host is gone),
// less those that are not the cell's own (OwnAddresses), and of the rest less those that
// another host of the cell shows, which is not lost (SharedHostAddresses). In that order:
// whose an address is does not depend on who else states it.
//
// Required is set even if no address is left. That is when it matters: nothing
// else then tells the enforcers that a host may still write. An operator's order sets it
// without a lost host too if nets need it (mayRunOn).
func (r *Reconciler) hostCut(ctx context.Context, a *runtimev1alpha1.MachineInstance, nets []runtimev1alpha1.NetworkAttachment) (cut HostCut, err error) {
	cells := &computev1alpha1.ComputeCellList{}
	if err := r.APIReader.List(ctx, cells); err != nil {
		return cut, fmt.Errorf("listing the cells of epoch %d's host: %w", a.Spec.Epoch, err)
	}
	on := ptr.Deref(a.Spec.CellRef, runtimev1alpha1.CellObjectReference{})
	cell := cellIn(cells.Items, on.UID)
	if lostHost(a, cell) == nil && RecoveryHeld(a) == nil {
		if a.Status.Delegation.RevokeReason == runtimev1alpha1.FenceReasonManual {
			cut.Required, err = r.mayRunOn(ctx, nets)
		}
		return cut, err
	}
	cut.Required = true
	if len(a.Status.HostAddresses) == 0 || a.Spec.CellRef == nil {
		return cut, nil
	}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, instances); err != nil {
		return cut, fmt.Errorf("listing the instances for the host of a Fence: %w", err)
	}
	own, foreign := OwnAddresses(a.Status.HostAddresses, on.UID, cells.Items)
	shared := sets.New(SharedHostAddresses(own, a, cell, instances.Items)...)
	cut.Shared, cut.Foreign = sorted(shared), sorted(sets.New(foreign...))
	cut.Addresses = sorted(sets.New(own...).Difference(shared))
	return cut, nil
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
// gone is done. One replaced under its name refuses the write, and is evaluated
// in a pass of its own. A Fence being deleted, which can no longer be held, is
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
	return r.setRecovery(ctx, m, m.Status.Epoch, Recovered(m.Status.Epoch))
}

// showHeld shows on m that the cell of its assignment a recovers nobody from its lost host
// now (RecoveryHeld), or waits for that host's return, as a network of the Machine cannot
// cut it off, and reports whether that is so. On the operator's word it is recovered all the
// same (GoAhead). Once it is not so any more, and the machine runs, the word goes.
func (r *Reconciler) showHeld(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (bool, ctrl.Result, error) {
	if back := localRecovery(a, runtimev1alpha1.ReasonHostFencingUnavailable); back != nil {
		res, err := r.setRecovery(ctx, m, m.Status.Epoch, metav1.Condition{Status: metav1.ConditionFalse,
			Reason: computev1alpha1.ReasonHostFencingUnavailable, Message: back.Message})
		return true, res, err
	}
	if held := RecoveryHeld(a); held != nil {
		res, err := r.setRecovery(ctx, m, m.Status.Epoch, HostsLost(m, held.Message))
		return true, res, err
	}
	if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery); c == nil ||
		c.Reason != computev1alpha1.ReasonHostsLost && c.Reason != computev1alpha1.ReasonHostFencingUnavailable {
		return false, ctrl.Result{}, nil
	}
	res, err := r.settle(ctx, m, a)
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
// Each Fence is held or let go as releaseFence decides. It reports whether a
// Fence of m, or a grant one covers, still holds back m's deletion after this
// pass (held).
func (r *Reconciler) releaseFenced(ctx context.Context, m *computev1alpha1.Machine, deleting bool) (held bool, err error) {
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return false, fmt.Errorf("listing fences: %w", err)
	}
	for i := range fences.Items {
		f := &fences.Items[i]
		if f.Spec.MachineRef.UID != m.UID {
			continue
		}
		h, err := r.releaseFence(ctx, m, f, deleting)
		held = held || h
		if err != nil {
			return held, err
		}
	}
	return held, nil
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

// finalize ends the delegations of m, which is being deleted, and lets m go once every one
// is Revoked and released: nothing ends one after it is gone but releaseStrays. What still
// runs is stopped by its cell, which then lets go of what it had; a Lost cell, with its
// exclusion confirmed, and an operator's order have it fenced instead (see endAssignments).
// Then it waits until nothing its Complete Fences cover still holds the broker's finalizer,
// and lets the Fences go (see releaseFenced). Last it removes FinalizerRelease, and only that
// entry (see applyutil.DropFinalizer): a foreground or orphaning deletion keeps
// its foregroundDeletion or orphan finalizer. The Fences are released even when
// m no longer carries FinalizerRelease.
func (r *Reconciler) finalize(ctx context.Context, m *computev1alpha1.Machine) (ctrl.Result, error) {
	none, end := true, endState{}
	if m.Status.Epoch > 0 {
		var err error
		if none, end, err = r.endAssignments(ctx, m); err != nil {
			return ctrl.Result{}, err
		}
	}
	held, err := r.releaseFenced(ctx, m, true)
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
	// Ineligible is the instance controller's, and lists by it.
	if err := index.Provider.Add(mgr.GetFieldIndexer(), &runtimev1alpha1.HostProviderStatus{}); err != nil {
		return err
	}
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
// (drainTurn).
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
