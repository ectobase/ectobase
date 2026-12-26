// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"fmt"
	"slices"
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
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// FieldManager is the server-side-apply field manager of the scheduler.
const FieldManager = "ectobase-scheduler"

// constrained reports whether a grant's provider has at least constrained it;
// a Ready grant was constrained before it was placed and made Ready.
func constrained(phase runtimev1alpha1.GrantPhase) bool {
	return phase == runtimev1alpha1.GrantPhaseConstrained || phase == runtimev1alpha1.GrantPhaseReady
}

// ReasonGrantOnOtherCell: a grant of a committed instance is assigned to
// another cell than the instance's (by name or UID), or a grant of an
// uncommitted one to any cell. Grants never move between cells (their
// cellRef is set once), so the instance stays Scheduled=False until the
// grant is replaced. A grant is assigned only to its instance's committed
// cell (GrantAssignment), so only a restore or a bug leaves one here.
const ReasonGrantOnOtherCell = "GrantOnOtherCell"

// Reconciler places MachineInstances on ComputeCells. It runs a single
// worker, so two placements never race for the same cell's last slot.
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
	cell  runtimev1alpha1.CellObjectReference
	class string
}

// grant is the part of a NetworkAttachment or VolumeAttachment the scheduler needs.
type grant struct {
	name     string
	uid      types.UID
	rv       string
	network  bool
	nic      netclass.NIC // a network grant's ask of a host's plugins
	cellRef  *runtimev1alpha1.CellObjectReference
	label    string // the cell its label names
	topology []metav1.LabelSelector
	reserved bool // no object yet: the instance only holds a place
	// provider serves the grant; none (a grant of no pool or plugin) is zero.
	provider computev1alpha1.CellServingProvider
}

// plugin and pool are the providers of a network grant and of a volume grant.
func plugin(ref *runtimev1alpha1.NetworkPluginReference) (p computev1alpha1.CellServingProvider) {
	if ref != nil {
		p.Kind, p.Name = string(runtimev1alpha1.ProviderNetworkPlugin), ref.Name
	}
	return p
}

func pool(ref *runtimev1alpha1.StorageProviderReference) (p computev1alpha1.CellServingProvider) {
	if ref != nil {
		p.Kind, p.Name = string(runtimev1alpha1.ProviderVolumePool), ref.Name
	}
	return p
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(ctx, req.NamespacedName, inst); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// An assignment whose delegation is ending gets no cell, nor do its
	// grants. The placement is guarded by the resourceVersion of this read,
	// so one decided before Revoking was written is refused.
	if !inst.DeletionTimestamp.IsZero() || instance.DelegationEnding(inst) {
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
	if placed, ok := r.placement(inst); ok {
		// Placement is sticky. The instance's cellRef is the commit; grants
		// follow it: applying the placement to the instance and every
		// grant assigns grants added after placement, or left unassigned by
		// an interrupted placement, to the committed cell, and restores a
		// cell label that was lost. A grant's cellRef is set once
		// (validation): one that names another cell cannot follow, and is
		// reported.
		for _, g := range grants {
			if g.cellRef != nil && *g.cellRef != placed {
				return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionFalse, ReasonGrantOnOtherCell,
					fmt.Sprintf("grant %s is assigned to cell %s (%s), the instance to %s (%s): grants never move between cells", g.name, g.cellRef.Name, g.cellRef.UID, placed.Name, placed.UID))
			}
		}
		// Nothing is applied that the read shows on all of them: every event of
		// the instance and of its grants comes here. With anything left to place
		// the instance is applied too, first: that fails if it changed since it
		// was read, as when its delegation began to end.
		if !placedOn(inst.Spec.CellRef, inst.Labels[runtimev1alpha1.LabelCell], placed) || slices.ContainsFunc(grants, func(g grant) bool { return !g.on(placed) }) {
			if err := r.placeInstance(ctx, inst, placed); err != nil {
				return retryStale(err)
			}
			if err := r.place(ctx, inst.Namespace, grants, placed); err != nil {
				return retryStale(err)
			}
		}
		return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonScheduled,
			fmt.Sprintf("placed on cell %s", placed.Name))
	}

	// A grant of an uncommitted instance that already names a cell could
	// follow no cell chosen now but its own (its cellRef is set once): it
	// is reported, not placed.
	for _, g := range grants {
		if g.cellRef != nil {
			return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionFalse, ReasonGrantOnOtherCell,
				fmt.Sprintf("grant %s is assigned to cell %s before its instance was committed: grants never move between cells", g.name, g.cellRef.Name))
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
		if g.provider.Name != "" {
			request.Providers = append(request.Providers, g.provider)
		}
	}

	if err := r.moving(ctx, inst, &request); err != nil {
		return ctrl.Result{}, err
	}

	placed, err := r.placed(ctx, request.Class)
	if err != nil {
		return ctrl.Result{}, err
	}

	cells := &computev1alpha1.ComputeCellList{}
	if err := r.List(ctx, cells); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing cells: %w", err)
	}
	// A cell takes new instances only while it is placeable (plan A D-A14).
	candidates, rejections := Feasible(request, cells.Items, placed, cell.Placeable)
	candidates = Avoid(candidates, request.AvoidCells)
	choice, ok := Prefer(candidates, request.HeldCell)
	if !ok {
		choice, ok = Prefer(candidates, request.PreviousCell)
	}
	if !ok {
		choice, ok = Choose(candidates)
	}
	if !ok {
		// Cell changes re-enqueue unplaced instances.
		return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionFalse, runtimev1alpha1.ReasonUnschedulable, rejections.String())
	}

	// Instance first (cell-controllers spec §3.4): the instance's cellRef is
	// the durable decision, and it is counted at once, before any grant is
	// assigned. A grant is then assigned to the committed cell only; its
	// cellRef is immutable once set, so no grant ever moves between cells.
	// An interruption leaves an unplaced instance (retried from the start)
	// or a placed one with unassigned grants (placement(inst) resumes it).
	// A grant or the instance that is gone ends the placement: its deletion,
	// or the instance spec change that removed it, re-enqueues the instance.
	if err := r.placeInstance(ctx, inst, choice.Cell); err != nil {
		return retryStale(err)
	}
	r.assume(inst.UID, choice.Cell, request.Class)
	if err := r.place(ctx, inst.Namespace, grants, choice.Cell); err != nil {
		return retryStale(err)
	}
	return ctrl.Result{}, r.setScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonScheduled,
		fmt.Sprintf("placed on cell %s", choice.Cell.Name))
}

// moving adds to req what a move of the Machine of inst from cell to cell means for
// inst. The cell of its assignment said that it has no place for it, so it is not asked
// for one. The next assignment goes where an instance of an earlier epoch holds a place
// for it, on a host that is not lost.
func (r *Reconciler) moving(ctx context.Context, inst *runtimev1alpha1.MachineInstance, req *Request) error {
	all := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, all, client.InNamespace(inst.Namespace), index.MachineUID.Is(string(inst.Spec.MachineRef.UID))); err != nil {
		return fmt.Errorf("listing the instances of the machine: %w", err)
	}
	for i := range all.Items {
		o := &all.Items[i]
		if o.Spec.Epoch >= inst.Spec.Epoch || !o.DeletionTimestamp.IsZero() {
			continue
		}
		asks := meta.FindStatusCondition(o.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
		switch {
		case inst.Spec.Reservation != nil:
			if o.Spec.Role == runtimev1alpha1.RoleAssignment && asks != nil && asks.Status == metav1.ConditionTrue && asks.Reason == runtimev1alpha1.ReasonNoPlaceInCell {
				req.FullCell = o.Spec.CellRef
			}
		case o.Spec.Reservation != nil && o.Status.HostRef != nil && !meta.IsStatusConditionTrue(o.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested):
			req.HeldCell = o.Spec.CellRef
		}
	}
	return nil
}

// placeInstance applies inst's placement on cell: its cellRef, cell label
// and placed-at annotation, guarded by inst's UID and the resourceVersion it was read at (see place).
func (r *Reconciler) placeInstance(ctx context.Context, inst *runtimev1alpha1.MachineInstance, cell runtimev1alpha1.CellObjectReference) error {
	placement := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithResourceVersion(inst.ResourceVersion).
		WithLabels(map[string]string{runtimev1alpha1.LabelCell: cell.Name}).
		WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(cellRefOf(cell)))
	// The commit carries its time (plan A D-A9), written once: a first
	// commit stamps it, a re-applied placement keeps it. Validation admits
	// it only in the update that sets the cellRef. It is stamped before the
	// apply, so it is at or before the commit: conservative, a placement
	// never reads as later than it was. An instance committed before the
	// annotation existed gets none (its PlacedAt falls back to the Scheduled
	// condition); omitting it removes nothing, since no apply of this field
	// manager ever set it.
	if at, ok := inst.Annotations[runtimev1alpha1.AnnotationPlacedAt]; ok {
		placement.WithAnnotations(map[string]string{runtimev1alpha1.AnnotationPlacedAt: at})
	} else if inst.Spec.CellRef == nil {
		placement.WithAnnotations(map[string]string{runtimev1alpha1.AnnotationPlacedAt: r.now().UTC().Format(time.RFC3339)})
	}
	if err := r.Apply(ctx, placement, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("placing instance: %w", err)
	}
	// A first placement bumps metadata.generation; take the generation the
	// apiserver actually assigned from its response instead of the one on
	// the pre-placement inst, so setScheduled stamps a current
	// ObservedGeneration rather than one that is already a generation stale.
	// Its status apply is guarded by the resourceVersion of the response.
	if placement.Generation != nil {
		inst.Generation = *placement.Generation
	}
	if placement.ResourceVersion != nil {
		inst.ResourceVersion = *placement.ResourceVersion
	}
	return nil
}

// placedOn reports whether an object with this cellRef and cell label is placed on cell.
func placedOn(ref *runtimev1alpha1.CellObjectReference, label string, cell runtimev1alpha1.CellObjectReference) bool {
	return ref != nil && *ref == cell && label == cell.Name
}

// on reports whether nothing is left to do for g once its instance is placed on cell.
func (g grant) on(cell runtimev1alpha1.CellObjectReference) bool {
	return g.reserved || placedOn(g.cellRef, g.label, cell)
}

// grants loads the instance's grants. ready is false while any of them is
// missing or not yet Constrained by its provider.
func (r *Reconciler) grants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) ([]grant, bool, error) {
	var grants []grant
	if r := inst.Spec.Reservation; r != nil {
		// It only holds a place yet. What its grants will ask is known; there is
		// none to assign.
		for _, f := range r.Interfaces {
			nic := netclass.FromGrant(&runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{
				Interface: f.Name, PluginRef: f.PluginRef, Selectors: f.Selectors, DeviceKinds: f.DeviceKinds}})
			grants = append(grants, grant{reserved: true, network: true, nic: nic, topology: f.AllowedTopology, provider: plugin(f.PluginRef)})
		}
		for _, v := range r.Volumes {
			grants = append(grants, grant{reserved: true, topology: v.AllowedTopology, provider: pool(v.StorageProviderRef)})
		}
		return grants, true, nil
	}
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
		grants = append(grants, grant{name: na.Name, uid: na.UID, rv: na.ResourceVersion, network: true, nic: netclass.FromGrant(na), cellRef: na.Spec.CellRef, label: na.Labels[runtimev1alpha1.LabelCell], topology: na.Status.AllowedTopology, provider: plugin(na.Spec.PluginRef)})
	}
	for _, vol := range inst.Spec.Volumes {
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
		grants = append(grants, grant{name: va.Name, uid: va.UID, rv: va.ResourceVersion, cellRef: va.Spec.CellRef, label: va.Labels[runtimev1alpha1.LabelCell], topology: va.Status.AllowedTopology, provider: pool(va.Spec.StorageProviderRef)})
	}
	return grants, true, nil
}

// place sets cellRef on the given grants that do not show it, each apply guarded by the
// grant's UID and the resourceVersion it was read at. Grants follow their
// committed instance: cell is the instance's cellRef, written before. Placement is
// sticky, and a cache that has not seen a placement yet, with no assumption to cover it
// (after a leader change), would otherwise move it: the guard turns that into
// a conflict, which is retried once the cache shows the placement (see
// retryStale).
func (r *Reconciler) place(ctx context.Context, namespace string, grants []grant, cell runtimev1alpha1.CellObjectReference) error {
	for _, g := range grants {
		if g.on(cell) {
			continue
		}
		var obj runtime.ApplyConfiguration
		if g.network {
			obj = runtimeac.NetworkAttachment(g.name, namespace).
				WithUID(g.uid).
				WithResourceVersion(g.rv).
				WithLabels(map[string]string{runtimev1alpha1.LabelCell: cell.Name}).
				WithSpec(runtimeac.NetworkAttachmentSpec().WithCellRef(cellRefOf(cell)))
		} else {
			obj = runtimeac.VolumeAttachment(g.name, namespace).
				WithUID(g.uid).
				WithResourceVersion(g.rv).
				WithLabels(map[string]string{runtimev1alpha1.LabelCell: cell.Name}).
				WithSpec(runtimeac.VolumeAttachmentSpec().WithCellRef(cellRefOf(cell)))
		}
		if err := r.Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return fmt.Errorf("placing grant %s: %w", g.name, err)
		}
	}
	return nil
}

// placed counts, per cell UID, the instances of class central has placed
// there:
// those the cache shows with a cellRef, plus assumed placements the cache has
// not caught up with yet. A terminating instance does not count, as the
// cell's allocated count leaves its terminating copies out: the room it
// still holds on a host until its computelet released it is out of the
// cell's allocatable already (hostscheduler.Capacity).
func (r *Reconciler) placed(ctx context.Context, class string) (map[types.UID]int64, error) {
	// Every instance, but not a copy of each: they are the cache's own and are only read here.
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances, client.UnsafeDisableDeepCopy); err != nil {
		return nil, fmt.Errorf("listing instances: %w", err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	counts := map[types.UID]int64{}
	present := map[types.UID]bool{}
	for i := range instances.Items {
		inst := &instances.Items[i]
		present[inst.UID] = true
		if inst.Spec.CellRef == nil {
			continue
		}
		delete(r.assumed, inst.UID) // the cache has caught up
		if inst.Spec.Class.Name == class && inst.DeletionTimestamp.IsZero() {
			counts[inst.Spec.CellRef.UID]++
		}
	}
	for uid, a := range r.assumed {
		if !present[uid] {
			delete(r.assumed, uid) // the instance is gone
			continue
		}
		if a.class == class {
			counts[a.cell.UID]++
		}
	}
	return counts, nil
}

func (r *Reconciler) assume(uid types.UID, cell runtimev1alpha1.CellObjectReference, class string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.assumed == nil {
		r.assumed = map[types.UID]assumption{}
	}
	r.assumed[uid] = assumption{cell: cell, class: class}
}

// placement returns the cell inst is placed on: its cellRef, or else the
// cell this scheduler assumed for it.
func (r *Reconciler) placement(inst *runtimev1alpha1.MachineInstance) (runtimev1alpha1.CellObjectReference, bool) {
	if inst.Spec.CellRef != nil {
		return *inst.Spec.CellRef, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.assumed[inst.UID]
	return a.cell, ok
}

// cellRefOf is the apply configuration of a cell reference.
func cellRefOf(c runtimev1alpha1.CellObjectReference) *runtimeac.CellObjectReferenceApplyConfiguration {
	return runtimeac.CellObjectReference().WithName(c.Name).WithUID(c.UID)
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
// unchanged placed instance don't churn the object. The apply is guarded by the
// resourceVersion inst was read at: a cache that does not show the condition yet
// would set it anew. The event of what it lacks brings the next pass.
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
		WithResourceVersion(inst.ResourceVersion).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(condition))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("setting %s condition: %w", runtimev1alpha1.ConditionScheduled, err))
	}
	return nil
}

// unplaced finds the instances that have no cell yet.
var unplaced = index.Index{Name: "scheduler/unplaced", Of: func(obj client.Object) []string {
	if inst, ok := obj.(*runtimev1alpha1.MachineInstance); ok && inst.Spec.CellRef == nil {
		return []string{"true"}
	}
	return nil
}}

// SetupWithManager registers the scheduler with a single worker.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	for _, x := range []index.Index{index.MachineUID, unplaced} {
		if err := x.Add(mgr.GetFieldIndexer(), &runtimev1alpha1.MachineInstance{}); err != nil {
			return err
		}
	}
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

	// A cell change that may change where instances fit (PlacementChanged)
	// may make unplaced instances schedulable.
	cellToUnplaced := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		instances := &runtimev1alpha1.MachineInstanceList{}
		if err := r.List(ctx, instances, unplaced.Is("true")); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range instances.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&instances.Items[i])})
		}
		return reqs
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("scheduler").
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.NetworkAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.VolumeAttachment{}, grantToInstance).
		// A cell turning placeable (registered, connected, reporting, ...),
		// or changing its labels or capacity, may make unplaced instances
		// schedulable.
		Watches(&computev1alpha1.ComputeCell{}, cellToUnplaced, builder.WithPredicates(predicate.Funcs{
			UpdateFunc: func(e event.UpdateEvent) bool {
				old, oldOK := e.ObjectOld.(*computev1alpha1.ComputeCell)
				cur, curOK := e.ObjectNew.(*computev1alpha1.ComputeCell)
				return !oldOK || !curOK || PlacementChanged(old, cur)
			},
		})).
		// A deleted instance, or one that starts terminating, frees its slot
		// even if its cell never accounted for it, in which case no cell
		// status change would follow.
		Watches(&runtimev1alpha1.MachineInstance{}, cellToUnplaced, builder.WithPredicates(predicate.Funcs{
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

// PlacementChanged reports whether a cell's update may change where
// instances are placed: its spec, labels, deletion, capacity report
// (classes, network profiles), the providers that serve it, or the status of
// Lost or one of the placeable conditions. A health report alone (every 30 s
// per cell) does not wake the scheduler.
func PlacementChanged(old, cur *computev1alpha1.ComputeCell) bool {
	if !apiequality.Semantic.DeepEqual(old.Spec, cur.Spec) || old.DeletionTimestamp.IsZero() != cur.DeletionTimestamp.IsZero() ||
		!apiequality.Semantic.DeepEqual(old.Labels, cur.Labels) ||
		!apiequality.Semantic.DeepEqual(old.Status.Classes, cur.Status.Classes) ||
		!apiequality.Semantic.DeepEqual(old.Status.NetworkProfiles, cur.Status.NetworkProfiles) ||
		!slices.Equal(old.Status.ServingProviders, cur.Status.ServingProviders) {
		return true
	}
	for _, t := range append([]string{computev1alpha1.ConditionLost}, cell.PlaceableConditions...) {
		if meta.IsStatusConditionTrue(old.Status.Conditions, t) != meta.IsStatusConditionTrue(cur.Status.Conditions, t) {
			return true
		}
	}
	return false
}
