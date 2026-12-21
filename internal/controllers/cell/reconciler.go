// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"fmt"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/liveness"
)

const (
	// FieldManager is the CellReconciler's field manager: the conditions it
	// writes on a ComputeCell, Lost (interim, plan A D-A13) among them.
	FieldManager = "ectobase-cell"
	// DefaultCellGrace is how long a cell's heartbeat Lease must stay
	// expired before the cell is Lost, unless configured otherwise
	// (--cell-grace).
	DefaultCellGrace = 5 * time.Minute
	// DefaultLeaseDurationMax is the longest heartbeat Lease duration
	// trusted unless configured otherwise (--cell-lease-duration-max).
	DefaultLeaseDurationMax = computev1alpha1.CellLeaseDurationMax
)

// Reconciler is the CellReconciler (cell-controllers spec §3, §4): per
// ComputeCell it keeps the cell's Kubernetes objects, its finalizer and
// retirement, and the central-written conditions Registered, Connected,
// HealthReported and Retired; until execution authority (plan C), it also
// declares the cell Lost when the heartbeat Lease stayed expired for
// CellGrace.
//
// Renewals of the heartbeat Lease count only from the registered holder
// (the cell's CellIdentity UID), timed by the local clock as they are seen
// (liveness.Observer), never by comparing a renewTime with it. After it
// starts, or takes leadership, nothing is seen renewed yet, so it declares
// nothing Lost until a whole Lease duration plus CellGrace has passed
// (Frozen): a restarted central never takes its own downtime for a loss.
// Only an operator clears Lost.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache (retirement's emptiness).
	APIReader client.Reader
	// CellGrace is how long the heartbeat must stay expired before the
	// cell is Lost (interim; DefaultCellGrace if zero).
	CellGrace time.Duration
	// LeaseDurationMax caps the heartbeat Lease duration a cell writes: a
	// longer one counts as this long (DefaultLeaseDurationMax if zero), so
	// a cell cannot stay Connected, or keep itself from Lost, for longer
	// by declaring a long Lease.
	LeaseDurationMax time.Duration
	// HealthDeadline is how long a health sequence may stand still before
	// HealthReported turns False (DefaultHealthDeadline if zero).
	HealthDeadline time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	leases  liveness.Observer
	reports SequenceObserver
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cc := &computev1alpha1.ComputeCell{}
	if err := r.Get(ctx, req.NamespacedName, cc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	deleting := !cc.DeletionTimestamp.IsZero()
	if deleting && !controllerutil.ContainsFinalizer(cc, computev1alpha1.FinalizerCellProtection) {
		return ctrl.Result{}, nil
	}
	// A cell being deleted is released once it is Retired and empty; until
	// then it stays a cell like any other: its objects, its conditions and
	// (interim) its heartbeat loss go on.
	if deleting {
		if done, err := r.finalize(ctx, cc); done || err != nil {
			return ctrl.Result{}, err
		}
	} else if !controllerutil.ContainsFinalizer(cc, computev1alpha1.FinalizerCellProtection) {
		controllerutil.AddFinalizer(cc, computev1alpha1.FinalizerCellProtection)
		if err := r.Update(ctx, cc); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	if err := ensure(ctx, r.Client, Objects(cc)); err != nil {
		return ctrl.Result{}, err
	}
	sa := &corev1.ServiceAccount{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: cc.Name}, sa); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		sa = nil
	}
	lease := &coordinationv1.Lease{}
	leaseKey := types.NamespacedName{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)}
	if err := r.Get(ctx, leaseKey, lease); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		lease = nil
	}
	lease = CapLeaseDuration(lease, r.leaseDurationMax())

	now := r.now()
	registered := Registered(cc, sa)
	connected, next := r.connected(cc, lease, now)
	reported, reportNext := r.healthReported(cc, now)
	retired, err := r.retired(ctx, cc, r.cachedWorkload)
	if err != nil {
		return ctrl.Result{}, err
	}
	if deleting && retired == nil {
		retired = &metav1.Condition{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonDeletionWaits,
			ObservedGeneration: cc.Generation, Message: "the cell is being deleted: its deletion waits for lifecycle Retired and an empty cell"}
	}
	lost, lossNext := r.heartbeatLoss(cc, lease, now)
	set := append([]metav1.Condition{registered, connected, reported}, conditionsOf(retired)...)
	set = append(set, conditionsOf(lost)...)
	if err := r.writeConditions(ctx, cc, set, retiredUnlessSet(retired)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: minPositive(next, reportNext, lossNext)}, nil
}

// registeredHolder reports whether lease is renewed by the cell's
// registered CellIdentity.
func registeredHolder(cc *computev1alpha1.ComputeCell, lease *coordinationv1.Lease) bool {
	reg := cc.Status.Registration
	return reg != nil && lease != nil && lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == string(reg.CellIdentityUID)
}

// connected is the cell's Connected condition, and when to look again:
// True while the registered holder's renewals of the heartbeat Lease are
// seen to happen and it is live by the local clock; Unknown (Observing)
// while it is live only by a renewTime first seen (after a start or a
// leadership change: an old renewTime is no evidence of a live cell);
// False once it expired without a renewal seen.
func (r *Reconciler) connected(cc *computev1alpha1.ComputeCell, lease *coordinationv1.Lease, now time.Time) (metav1.Condition, time.Duration) {
	c := metav1.Condition{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonHeartbeatStale, ObservedGeneration: cc.Generation}
	key := types.NamespacedName{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)}
	if !registeredHolder(cc, lease) {
		// Another holder's renewals (an earlier identity's, or none) never
		// count: what was seen of the Lease is forgotten.
		r.leases.Forget(key)
		c.Message = "no renewal of the heartbeat Lease from the registered holder"
		return c, 0
	}
	if r.leases.Renewed(lease, now) {
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, computev1alpha1.ReasonHeartbeatFresh, "the registered holder renews the heartbeat Lease"
		return c, r.leases.Next(lease, now, 0)
	}
	if r.leases.Live(lease, now) {
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, computev1alpha1.ReasonObserving, "no renewal of the heartbeat Lease seen yet since this controller started observing"
		return c, r.leases.Next(lease, now, 0)
	}
	c.Message = "the heartbeat Lease expired by this clock"
	return c, 0
}

// heartbeatLoss (interim, plan A D-A13; plan C replaces it with execution
// authority) is the cell's Lost condition to set once the registered
// holder's renewals stayed away for CellGrace beyond the Lease's expiry
// (nil while they did not, or the cell is Lost already: Lost is never
// set back by this controller, only an operator clears it), and when to
// look again. Its lastTransitionTime is the loss's time
// (writeConditions' clock), which the lifecycle controller compares
// placements with.
func (r *Reconciler) heartbeatLoss(cc *computev1alpha1.ComputeCell, lease *coordinationv1.Lease, now time.Time) (*metav1.Condition, time.Duration) {
	if !registeredHolder(cc, lease) || meta.IsStatusConditionTrue(cc.Status.Conditions, computev1alpha1.ConditionLost) {
		return nil, 0
	}
	if !r.leases.Lost(lease, now, r.cellGrace()) {
		// A Lease lapsing makes no event: look again when it would be Lost.
		return nil, r.leases.Next(lease, now, r.cellGrace())
	}
	expiry, _ := r.leases.Expiry(lease, now)
	return &metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonHeartbeatLost,
		ObservedGeneration: cc.Generation,
		Message:            fmt.Sprintf("the cell's heartbeat Lease expired at %s, by this clock, and was not renewed within %s", expiry.UTC().Format(time.RFC3339), r.cellGrace())}, 0
}

// writeConditions sets conds on the cell, removes the conditions of the
// types in drop, and writes its status if anything changed, at the
// resourceVersion it was read at: a conflict is dropped, the change behind
// it enqueues the cell again.
func (r *Reconciler) writeConditions(ctx context.Context, cc *computev1alpha1.ComputeCell, conds []metav1.Condition, drop []string) error {
	updated := cc.DeepCopy()
	changed := false
	now := metav1.NewTime(r.now())
	for _, c := range conds {
		c.LastTransitionTime = now
		changed = meta.SetStatusCondition(&updated.Status.Conditions, c) || changed
	}
	for _, t := range drop {
		changed = meta.RemoveStatusCondition(&updated.Status.Conditions, t) || changed
	}
	if !changed {
		return nil
	}
	if err := r.Status().Update(ctx, updated); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("writing the conditions of cell %s: %w", cc.Name, err)
	}
	return nil
}

// CapLeaseDuration returns lease with its duration at most max (a copy
// when it caps; nil stays nil).
func CapLeaseDuration(lease *coordinationv1.Lease, max time.Duration) *coordinationv1.Lease {
	if lease == nil || lease.Spec.LeaseDurationSeconds == nil || time.Duration(*lease.Spec.LeaseDurationSeconds)*time.Second <= max {
		return lease
	}
	capped := lease.DeepCopy()
	seconds := int32(max / time.Second)
	capped.Spec.LeaseDurationSeconds = &seconds
	return capped
}

func (r *Reconciler) leaseDurationMax() time.Duration {
	if r.LeaseDurationMax > 0 {
		return r.LeaseDurationMax
	}
	return DefaultLeaseDurationMax
}

func (r *Reconciler) cellGrace() time.Duration {
	if r.CellGrace > 0 {
		return r.CellGrace
	}
	return DefaultCellGrace
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// minPositive is the least of the positive durations, 0 if none is.
func minPositive(ds ...time.Duration) time.Duration {
	var m time.Duration
	for _, d := range ds {
		if d > 0 && (m == 0 || d < m) {
			m = d
		}
	}
	return m
}

// SetupWithManager registers the CellReconciler. A heartbeat Lease and a principal ServiceAccount (in CellNamespace) to
// their cell; the deletion of an instance or grant to the Retired cells of
// its cell. A leader-election runnable forgets every renewal and health
// report seen before this leadership began (Frozen, see liveness.Observer
// and SequenceObserver).
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	for _, obj := range []client.Object{&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.VolumeAttachment{}} {
		if err := mgr.GetFieldIndexer().IndexField(context.Background(), obj, cellIndex, cellsOf); err != nil {
			return err
		}
	}
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		r.leases.Reset()
		r.reports.Reset()
		<-ctx.Done()
		return nil
	})); err != nil {
		return err
	}
	byLease := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if obj.GetNamespace() != computev1alpha1.CellNamespace {
			return nil
		}
		cell, ok := strings.CutPrefix(obj.GetName(), computev1alpha1.CellLeaseName(""))
		if !ok || cell == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: cell}}}
	})
	byName := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if obj.GetNamespace() != computev1alpha1.CellNamespace {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: obj.GetName()}}}
	})
	// A workload leaving a Retired cell may empty it.
	byWorkload := handler.EnqueueRequestsFromMapFunc(r.cellsOfWorkload)
	deletions := builder.WithPredicates(predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("cell").
		For(&computev1alpha1.ComputeCell{}).
		Watches(&coordinationv1.Lease{}, byLease).
		Watches(&corev1.ServiceAccount{}, byName).
		Watches(&runtimev1alpha1.MachineInstance{}, byWorkload, deletions).
		Watches(&runtimev1alpha1.NetworkAttachment{}, byWorkload, deletions).
		Watches(&runtimev1alpha1.VolumeAttachment{}, byWorkload, deletions).
		Complete(r)
}
