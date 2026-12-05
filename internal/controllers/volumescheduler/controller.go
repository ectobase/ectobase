// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumescheduler

import (
	"context"
	"fmt"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
)

// FieldManager is the server-side-apply field manager of the volume scheduler.
const FieldManager = "ectobase-volume-scheduler"

// Reconciler places Volumes on VolumePools. It runs a single worker, so two
// placements never race for the same pool's last bytes.
type Reconciler struct {
	client.Client

	mu      sync.Mutex
	assumed map[types.UID]assumption
}

// assumption is a placement the scheduler made that its cache may not show yet.
type assumption struct {
	pool  string
	bytes int64
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	vol := &storagev1alpha1.Volume{}
	if err := r.Get(ctx, req.NamespacedName, vol); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !vol.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	// Placement is sticky. A placed Volume, or one this scheduler placed but
	// the cache does not show placed yet, is bound to its pool again: that
	// restores a lost pool label, and writes nothing when everything is
	// current. Scheduling it again would count its own assumption against it.
	if pool, ok := r.placement(vol); ok {
		return ctrl.Result{}, r.bind(ctx, vol, pool)
	}

	request, err := BuildRequest(vol)
	if err != nil {
		return ctrl.Result{}, r.setScheduled(ctx, vol, metav1.ConditionFalse, storagev1alpha1.ReasonNoFit, err.Error())
	}
	pools := &storagev1alpha1.VolumePoolList{}
	if err := r.List(ctx, pools); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing volume pools: %w", err)
	}
	placed, err := r.placed(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	candidates, rejections := Feasible(request, pools.Items, placed)
	choice, ok := Choose(candidates)
	if !ok {
		// VolumePool changes and Volume deletions re-enqueue unplaced Volumes.
		return ctrl.Result{}, r.setScheduled(ctx, vol, metav1.ConditionFalse, storagev1alpha1.ReasonNoFit, rejections.String())
	}
	if err := r.bind(ctx, vol, choice.Pool); err != nil {
		return ctrl.Result{}, err
	}
	r.assume(vol.UID, choice.Pool, request.Bytes)
	return ctrl.Result{}, nil
}

// bind places vol on pool:
//   - first the pool label, by an apply guarded by vol's UID; the pool's
//     volumepoollet caches Volumes by it
//   - then status.volumePoolRef and Scheduled=True in one status apply, the
//     commit point the volumepoollet acts on
//
// It writes nothing vol already shows. A Volume that is gone ends the
// binding without an error: its deletion re-enqueues the unplaced Volumes.
func (r *Reconciler) bind(ctx context.Context, vol *storagev1alpha1.Volume, pool string) error {
	if vol.Labels[storagev1alpha1.LabelVolumePool] != pool {
		label := storageac.Volume(vol.Name, vol.Namespace).
			WithUID(vol.UID).
			WithLabels(map[string]string{storagev1alpha1.LabelVolumePool: pool})
		if err := r.Apply(ctx, label, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			if isGone(err) {
				return nil
			}
			return fmt.Errorf("labelling volume: %w", err)
		}
	}
	condition, changed := scheduled(vol, metav1.ConditionTrue, storagev1alpha1.ReasonScheduled, fmt.Sprintf("placed on volume pool %s", pool))
	if ref := vol.Status.VolumePoolRef; ref != nil && ref.Name == pool && !changed {
		return nil
	}
	status := storageac.Volume(vol.Name, vol.Namespace).
		WithUID(vol.UID).
		WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool)).
			WithConditions(condition))
	if err := r.Status().Apply(ctx, status, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("placing volume: %w", err))
	}
	return nil
}

// setScheduled applies the Scheduled condition alone: an unplaced Volume has
// no volumePoolRef to write, and a placed one never loses it.
//
// The apply is guarded by vol's resourceVersion. It omits volumePoolRef, which
// this field manager owns once it has bound the Volume, so on a Volume placed
// after vol was read (a stale cache with no assumption to cover it, as after a
// leader change) it would remove the placement. The guard turns that into a
// conflict, dropped like the other gone cases: the cache catching up
// re-enqueues the Volume, and the next reconcile sees its placement.
func (r *Reconciler) setScheduled(ctx context.Context, vol *storagev1alpha1.Volume, status metav1.ConditionStatus, reason, message string) error {
	condition, changed := scheduled(vol, status, reason, message)
	if !changed {
		return nil
	}
	obj := storageac.Volume(vol.Name, vol.Namespace).
		WithUID(vol.UID).
		WithResourceVersion(vol.ResourceVersion).
		WithStatus(storageac.VolumeStatus().WithConditions(condition))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("setting %s condition: %w", storagev1alpha1.ConditionScheduled, err))
	}
	return nil
}

// scheduled returns vol's Scheduled condition with the given status, reason
// and message, stamped with vol's generation, and whether vol shows something
// else. lastTransitionTime is kept unless the status flips.
func scheduled(vol *storagev1alpha1.Volume, status metav1.ConditionStatus, reason, message string) (*metav1ac.ConditionApplyConfiguration, bool) {
	transition, changed := metav1.Now(), true
	if c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionScheduled); c != nil && c.Status == status {
		transition = c.LastTransitionTime
		changed = c.Reason != reason || c.Message != message || c.ObservedGeneration != vol.Generation
	}
	return metav1ac.Condition().
		WithType(storagev1alpha1.ConditionScheduled).
		WithStatus(status).
		WithReason(reason).
		WithMessage(message).
		WithObservedGeneration(vol.Generation).
		WithLastTransitionTime(transition), changed
}

// placed sums, per pool, the bytes central has placed there: the Volumes the
// cache shows placed (see Counts), plus assumed placements the cache has not
// caught up with yet.
func (r *Reconciler) placed(ctx context.Context) (map[string]int64, error) {
	vols := &storagev1alpha1.VolumeList{}
	if err := r.List(ctx, vols); err != nil {
		return nil, fmt.Errorf("listing volumes: %w", err)
	}
	placed := PlacedBytes(vols.Items)

	r.mu.Lock()
	defer r.mu.Unlock()
	present := map[types.UID]bool{}
	for i := range vols.Items {
		v := &vols.Items[i]
		present[v.UID] = true
		if v.Status.VolumePoolRef != nil {
			delete(r.assumed, v.UID) // the cache has caught up
		}
	}
	for uid, a := range r.assumed {
		if !present[uid] {
			delete(r.assumed, uid) // the Volume is gone
			continue
		}
		placed[a.pool] += a.bytes
	}
	return placed, nil
}

func (r *Reconciler) assume(uid types.UID, pool string, bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.assumed == nil {
		r.assumed = map[types.UID]assumption{}
	}
	r.assumed[uid] = assumption{pool: pool, bytes: bytes}
}

// placement returns the pool vol is placed on: its volumePoolRef, or else the
// pool this scheduler assumed for it.
func (r *Reconciler) placement(vol *storagev1alpha1.Volume) (string, bool) {
	if ref := vol.Status.VolumePoolRef; ref != nil {
		return ref.Name, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.assumed[vol.UID]
	return a.pool, ok
}

// isGone reports whether an apply guarded by a UID failed because its object
// was deleted: 404, or 409 for the UID precondition ("uid mismatch … no
// existing object was found"). As in the machine scheduler, a Volume deleted
// and re-created under the same name answers 422 instead, which is returned,
// so the reconcile backs off until the cache shows the new Volume.
func isGone(err error) bool {
	return apierrors.IsNotFound(err) || apierrors.IsConflict(err)
}

// ignoreGone drops the errors isGone recognizes.
func ignoreGone(err error) error {
	if isGone(err) {
		return nil
	}
	return err
}

// SetupWithManager registers the volume scheduler with a single worker.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Any VolumePool change (Ready, classes, capacity, labels) may make
	// unplaced Volumes fit.
	toUnplaced := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		vols := &storagev1alpha1.VolumeList{}
		if err := r.List(ctx, vols); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range vols.Items {
			if v := &vols.Items[i]; v.Status.VolumePoolRef == nil && v.DeletionTimestamp.IsZero() {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(v)})
			}
		}
		return reqs
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("volumescheduler").
		For(&storagev1alpha1.Volume{}).
		Watches(&storagev1alpha1.VolumePool{}, toUnplaced).
		// A deleted Volume frees its bytes even if its pool never accounted
		// for it, in which case no pool status change would follow.
		Watches(&storagev1alpha1.Volume{}, toUnplaced, builder.WithPredicates(predicate.Funcs{
			CreateFunc:  func(event.CreateEvent) bool { return false },
			UpdateFunc:  func(event.UpdateEvent) bool { return false },
			DeleteFunc:  func(event.DeleteEvent) bool { return true },
			GenericFunc: func(event.GenericEvent) bool { return false },
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}
