// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// FieldManager is the server-side-apply field manager of the scheduler.
const FieldManager = "ectobase-scheduler"

// constrained reports whether a grant's provider has at least constrained it;
// a Ready grant was constrained before it was placed and made Ready.
func constrained(phase runtimev1alpha1.GrantPhase) bool {
	return phase == runtimev1alpha1.GrantPhaseConstrained || phase == runtimev1alpha1.GrantPhaseReady
}

// ReasonGrantOnOtherPool: a grant of a committed instance is assigned to
// another pool than the instance's, or a grant of an uncommitted one to
// any pool. Grants never move between pools (their poolRef is set once),
// so the instance stays Scheduled=False until the grant is replaced. Only
// data from before instance-first placement can be in this state: a grant
// is assigned only to its instance's committed pool (GrantAssignment).
const ReasonGrantOnOtherPool = "GrantOnOtherPool"

// Reconciler places MachineInstances on MachinePools. It runs a single
// worker, so two placements never race for the same pool's last slot.
type Reconciler struct {
	client.Client
	// Now is the clock of the commit's placed-at time; nil is time.Now.
	Now func() time.Time

	mu      sync.Mutex
	assumed map[types.UID]assumption
}

func (r *Reconciler) now() time.Time {
	if r.Now == nil {
		return time.Now()
	}
	return r.Now()
}

// assumption is a placement the scheduler made that its cache may not show yet.
type assumption struct {
	pool, class string
}

// grant is the part of a NetworkAttachment or VolumeAttachment the scheduler needs.
type grant struct {
	name     string
	uid      types.UID
	rv       string
	network  bool
	nic      netclass.NIC // a network grant's ask of a host's plugins
	poolRef  *runtimev1alpha1.LocalObjectReference
	topology []metav1.LabelSelector
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(ctx, req.NamespacedName, inst); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !inst.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	grants, ready, err := r.grants(ctx, inst)
	if err != nil || !ready {
		// Grant status changes re-enqueue the instance.
		return ctrl.Result{}, err
	}

	// An instance this scheduler placed but the cache does not show placed yet
	// is placed all the same; scheduling it again would count its own
	// assumption against it and could move it.
	if pool, ok := r.placement(inst); ok {
		// Placement is sticky. The instance's poolRef is the commit; grants
		// follow it: re-applying the placement to the instance and every
		// grant assigns grants added after placement, or left unassigned by
		// an interrupted placement, to the committed pool, and restores a
		// pool label that was lost or predates the label. Applying an
		// unchanged placement writes nothing. A grant's poolRef is set once
		// (validation): one that names another pool cannot follow, and is
		// reported.
		for _, g := range grants {
			if g.poolRef != nil && g.poolRef.Name != pool {
				return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionFalse, ReasonGrantOnOtherPool,
					fmt.Sprintf("grant %s is assigned to pool %s, the instance to %s: grants never move between pools", g.name, g.poolRef.Name, pool))
			}
		}
		if err := r.placeInstance(ctx, inst, pool); err != nil {
			return retryStale(err)
		}
		if err := r.place(ctx, inst.Namespace, grants, pool); err != nil {
			return retryStale(err)
		}
		return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonScheduled,
			fmt.Sprintf("placed on pool %s", pool))
	}

	// A grant of an uncommitted instance that already names a pool could
	// follow no pool chosen now but its own (its poolRef is set once): only
	// data from before instance-first placement has one, and it is
	// reported, not placed.
	for _, g := range grants {
		if g.poolRef != nil {
			return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionFalse, ReasonGrantOnOtherPool,
				fmt.Sprintf("grant %s is assigned to pool %s before its instance was committed: grants never move between pools", g.name, g.poolRef.Name))
		}
	}

	topologies := make([][]metav1.LabelSelector, 0, len(grants))
	for _, g := range grants {
		topologies = append(topologies, g.topology)
	}
	request, err := BuildRequest(inst, topologies)
	if err != nil {
		return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionFalse, runtimev1alpha1.ReasonUnschedulable, err.Error())
	}
	for _, g := range grants {
		if g.network {
			request.NICs = append(request.NICs, g.nic)
		}
	}

	pools := &computev1alpha1.MachinePoolList{}
	if err := r.List(ctx, pools); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing pools: %w", err)
	}
	placed, err := r.placed(ctx, request.Class)
	if err != nil {
		return ctrl.Result{}, err
	}

	cells := &computev1alpha1.ComputeCellList{}
	if err := r.List(ctx, cells); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing cells: %w", err)
	}
	byName := make(map[string]*computev1alpha1.ComputeCell, len(cells.Items))
	for i := range cells.Items {
		byName[cells.Items[i].Name] = &cells.Items[i]
	}
	// A pool takes new instances only while its cell does (plan A D-A14).
	placeable := func(p *computev1alpha1.MachinePool) (bool, string) {
		if p.Spec.CellRef == nil {
			return cell.Placeable(nil, p)
		}
		return cell.Placeable(byName[p.Spec.CellRef.Name], p)
	}
	candidates, rejections := Feasible(request, pools.Items, placed, placeable)
	choice, ok := Prefer(candidates, request.PreviousPool)
	if !ok {
		choice, ok = Choose(candidates)
	}
	if !ok {
		// Pool changes re-enqueue unplaced instances.
		return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionFalse, runtimev1alpha1.ReasonUnschedulable, rejections.String())
	}

	// Instance first (cell-controllers spec §3.4): the instance's poolRef is
	// the durable decision, and it is counted at once, before any grant is
	// assigned. A grant is then assigned to the committed pool only; its
	// poolRef is immutable once set, so no grant ever moves between pools.
	// An interruption leaves an unplaced instance (retried from the start)
	// or a placed one with unassigned grants (placement(inst) resumes it).
	// A grant or the instance that is gone ends the placement: its deletion,
	// or the instance spec change that removed it, re-enqueues the instance.
	if err := r.placeInstance(ctx, inst, choice.Pool); err != nil {
		return retryStale(err)
	}
	r.assume(inst.UID, choice.Pool, request.Class)
	if err := r.place(ctx, inst.Namespace, grants, choice.Pool); err != nil {
		return retryStale(err)
	}
	return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonScheduled,
		fmt.Sprintf("placed on pool %s", choice.Pool))
}

// placeInstance applies inst's placement on pool: its poolRef, pool label and
// placed-at annotation,
// guarded by inst's UID and the resourceVersion it was read at (see place).
func (r *Reconciler) placeInstance(ctx context.Context, inst *runtimev1alpha1.MachineInstance, pool string) error {
	placement := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithResourceVersion(inst.ResourceVersion).
		WithLabels(map[string]string{runtimev1alpha1.LabelPool: pool}).
		WithSpec(runtimeac.MachineInstanceSpec().WithPoolRef(runtimeac.LocalObjectReference().WithName(pool)))
	// The commit carries its time (plan A D-A9), written once: a first
	// commit stamps it, a re-applied placement keeps it. Validation admits
	// it only in the update that sets the poolRef. It is stamped before the
	// apply, so it is at or before the commit: conservative, a placement
	// never reads as later than it was. An instance committed before the
	// annotation existed gets none (its PlacedAt falls back to the Scheduled
	// condition); omitting it removes nothing, since no apply of this field
	// manager ever set it.
	if at, ok := inst.Annotations[runtimev1alpha1.AnnotationPlacedAt]; ok {
		placement.WithAnnotations(map[string]string{runtimev1alpha1.AnnotationPlacedAt: at})
	} else if inst.Spec.PoolRef == nil {
		placement.WithAnnotations(map[string]string{runtimev1alpha1.AnnotationPlacedAt: r.now().UTC().Format(time.RFC3339)})
	}
	if err := r.Apply(ctx, placement, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("placing instance: %w", err)
	}
	// A first placement bumps metadata.generation; take the generation the
	// apiserver actually assigned from its response instead of the one on
	// the pre-placement inst, so setScheduled stamps a current
	// ObservedGeneration rather than one that is already a generation stale.
	if placement.Generation != nil {
		inst.Generation = *placement.Generation
	}
	return nil
}

// grants loads the instance's grants. ready is false while any of them is
// missing or not yet Constrained by its provider.
func (r *Reconciler) grants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) ([]grant, bool, error) {
	var grants []grant
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil
			}
			return nil, false, err
		}
		// A grant of another incarnation of the instance (its instanceUID)
		// is not this one's: not present yet.
		if na.Spec.InstanceUID != inst.UID || !constrained(na.Status.Phase) {
			return nil, false, nil
		}
		grants = append(grants, grant{name: na.Name, uid: na.UID, rv: na.ResourceVersion, network: true, nic: netclass.FromGrant(na), poolRef: na.Spec.PoolRef, topology: na.Status.AllowedTopology})
	}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, va); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil
			}
			return nil, false, err
		}
		if va.Spec.InstanceUID != inst.UID || !constrained(va.Status.Phase) {
			return nil, false, nil
		}
		grants = append(grants, grant{name: va.Name, uid: va.UID, rv: va.ResourceVersion, poolRef: va.Spec.PoolRef, topology: va.Status.AllowedTopology})
	}
	return grants, true, nil
}

// place sets poolRef on the given grants, each apply guarded by the grant's
// UID and the resourceVersion it was read at. Grants follow their committed
// instance: pool is the instance's poolRef, written before. Placement is
// sticky, and a
// cache that has not seen a placement yet, with no assumption to cover it
// (after a leader change), would otherwise move it: the guard turns that into
// a conflict, which is retried once the cache shows the placement (see
// retryStale).
func (r *Reconciler) place(ctx context.Context, namespace string, grants []grant, pool string) error {
	ref := runtimeac.LocalObjectReference().WithName(pool)
	for _, g := range grants {
		var obj runtime.ApplyConfiguration
		if g.network {
			obj = runtimeac.NetworkAttachment(g.name, namespace).
				WithUID(g.uid).
				WithResourceVersion(g.rv).
				WithLabels(map[string]string{runtimev1alpha1.LabelPool: pool}).
				WithSpec(runtimeac.NetworkAttachmentSpec().WithPoolRef(ref))
		} else {
			obj = runtimeac.VolumeAttachment(g.name, namespace).
				WithUID(g.uid).
				WithResourceVersion(g.rv).
				WithLabels(map[string]string{runtimev1alpha1.LabelPool: pool}).
				WithSpec(runtimeac.VolumeAttachmentSpec().WithPoolRef(ref))
		}
		if err := r.Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return fmt.Errorf("placing grant %s: %w", g.name, err)
		}
	}
	return nil
}

// placed counts, per pool, the instances of class central has placed there:
// those the cache shows with a poolRef, plus assumed placements the cache has
// not caught up with yet. A terminating instance does not count, as the
// pool's allocated count leaves its terminating copies out: the room it
// still holds on a host until its computelet released it is out of the pool's
// allocatable already (hostscheduler.Capacity).
func (r *Reconciler) placed(ctx context.Context, class string) (map[string]int64, error) {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances); err != nil {
		return nil, fmt.Errorf("listing instances: %w", err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	counts := map[string]int64{}
	present := map[types.UID]bool{}
	for i := range instances.Items {
		inst := &instances.Items[i]
		present[inst.UID] = true
		if inst.Spec.PoolRef == nil {
			continue
		}
		delete(r.assumed, inst.UID) // the cache has caught up
		if inst.Spec.Class.Name == class && inst.DeletionTimestamp.IsZero() {
			counts[inst.Spec.PoolRef.Name]++
		}
	}
	for uid, a := range r.assumed {
		if !present[uid] {
			delete(r.assumed, uid) // the instance is gone
			continue
		}
		if a.class == class {
			counts[a.pool]++
		}
	}
	return counts, nil
}

func (r *Reconciler) assume(uid types.UID, pool, class string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.assumed == nil {
		r.assumed = map[types.UID]assumption{}
	}
	r.assumed[uid] = assumption{pool: pool, class: class}
}

// placement returns the pool inst is placed on: its poolRef, or else the
// pool this scheduler assumed for it.
func (r *Reconciler) placement(inst *runtimev1alpha1.MachineInstance) (string, bool) {
	if inst.Spec.PoolRef != nil {
		return inst.Spec.PoolRef.Name, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.assumed[inst.UID]
	return a.pool, ok
}

// staleRetry is how soon an instance is reconciled again after a placement
// apply found an object changed since the cache read it.
const staleRetry = time.Second

// optimisticLockMsg is the apiserver's message for a write guarded by a
// resourceVersion that is no longer the object's.
const optimisticLockMsg = "the object has been modified"

// retryStale ends a placement whose apply failed. An object changed since
// the cache read it (a resourceVersion conflict) is not gone: the instance
// is reconciled again shortly, once the cache has caught up. An object that
// is gone ends the placement (see ignoreGone).
func retryStale(err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) && strings.Contains(err.Error(), optimisticLockMsg) {
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	}
	return ctrl.Result{}, ignoreGone(err)
}

// ignoreGone drops the errors of an apply whose object was deleted after the
// scheduler read it. Every apply carries the UID it read as a precondition,
// so the apiserver rejects it instead of creating an orphan: applying to a
// deleted object comes back 409 Conflict ("uid mismatch … no existing object
// was found"), which ignoreGone treats as gone, correctly, since there is
// nothing left to do for that object.
//
// Applying to a live object that was deleted and recreated after the
// scheduler read it is a different error: the old UID is now immutable on a
// different object, so the apiserver returns 422 Invalid
// ("metadata.uid: field is immutable"), which ignoreGone does NOT swallow.
// The reconcile errors and backs off until the cache catches up with the
// recreated object, which then gets scheduled fresh.
//
// Status applies get the same answers: the status subresource checks the
// UID too, so a stale Unschedulable condition never lands on a recreated
// instance.
func ignoreGone(err error) error {
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

// setScheduled applies the Scheduled condition. It writes nothing when the
// condition, including its ObservedGeneration, is unchanged, and keeps
// lastTransitionTime unless the status flips, so repeated reconciles of an
// unchanged placed instance don't churn the object.
func (r *Reconciler) setScheduled(ctx context.Context, inst *runtimev1alpha1.MachineInstance, status metav1.ConditionStatus, reason, message string) error {
	transition := metav1.Now()
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled); c != nil && c.Status == status {
		if c.Reason == reason && c.Message == message && c.ObservedGeneration == inst.Generation {
			return nil
		}
		transition = c.LastTransitionTime
	}
	condition := metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionScheduled).
		WithStatus(status).
		WithReason(reason).
		WithMessage(message).
		WithObservedGeneration(inst.Generation).
		WithLastTransitionTime(transition)
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(condition))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("setting %s condition: %w", runtimev1alpha1.ConditionScheduled, err))
	}
	return nil
}

// SetupWithManager registers the scheduler with a single worker.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	grantToInstance := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		var instance string
		switch g := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			instance = g.Spec.InstanceName
		case *runtimev1alpha1.VolumeAttachment:
			instance = g.Spec.InstanceName
		}
		if instance == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: instance}}}
	})

	// Any pool change (labels, capacity) may make unplaced instances schedulable.
	poolToUnplaced := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		instances := &runtimev1alpha1.MachineInstanceList{}
		if err := r.List(ctx, instances); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range instances.Items {
			if instances.Items[i].Spec.PoolRef == nil {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&instances.Items[i])})
			}
		}
		return reqs
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("scheduler").
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.NetworkAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.VolumeAttachment{}, grantToInstance).
		Watches(&computev1alpha1.MachinePool{}, poolToUnplaced).
		// A cell turning placeable (registered, connected, reporting, ...)
		// may make unplaced instances schedulable.
		Watches(&computev1alpha1.ComputeCell{}, poolToUnplaced, builder.WithPredicates(predicate.Funcs{
			UpdateFunc: func(e event.UpdateEvent) bool {
				old, oldOK := e.ObjectOld.(*computev1alpha1.ComputeCell)
				cur, curOK := e.ObjectNew.(*computev1alpha1.ComputeCell)
				return !oldOK || !curOK || PlaceabilityChanged(old, cur)
			},
		})).
		// A deleted instance, or one that starts terminating, frees its slot
		// even if its pool never accounted for it, in which case no pool
		// status change would follow.
		Watches(&runtimev1alpha1.MachineInstance{}, poolToUnplaced, builder.WithPredicates(predicate.Funcs{
			CreateFunc: func(event.CreateEvent) bool { return false },
			UpdateFunc: func(e event.UpdateEvent) bool {
				return e.ObjectOld.GetDeletionTimestamp().IsZero() && !e.ObjectNew.GetDeletionTimestamp().IsZero()
			},
			DeleteFunc:  func(event.DeleteEvent) bool { return true },
			GenericFunc: func(event.GenericEvent) bool { return false },
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}

// PlaceabilityChanged reports whether a cell's update may change where
// instances are placed: its spec, its deletion, or the status of one of
// the placeable conditions. A health report alone (every 30 s per cell)
// does not wake the scheduler.
func PlaceabilityChanged(old, cur *computev1alpha1.ComputeCell) bool {
	if !apiequality.Semantic.DeepEqual(old.Spec, cur.Spec) || old.DeletionTimestamp.IsZero() != cur.DeletionTimestamp.IsZero() {
		return true
	}
	for _, t := range cell.PlaceableConditions {
		if meta.IsStatusConditionTrue(old.Status.Conditions, t) != meta.IsStatusConditionTrue(cur.Status.Conditions, t) {
			return true
		}
	}
	return false
}
