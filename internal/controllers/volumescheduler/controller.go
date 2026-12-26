// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumescheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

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
	"github.com/ectobase/ectobase/internal/index"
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
		return retryStale(r.bind(ctx, vol, pool))
	}

	request, err := BuildRequest(vol)
	if err != nil {
		return retryStale(r.setScheduled(ctx, vol, metav1.ConditionFalse, storagev1alpha1.ReasonNoFit, err.Error()))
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
		// VolumePool changes, and Volume deletions and failures, re-enqueue
		// unplaced Volumes.
		return retryStale(r.setScheduled(ctx, vol, metav1.ConditionFalse, storagev1alpha1.ReasonNoFit, rejections.String()))
	}
	if err := r.bind(ctx, vol, choice.Pool); err != nil {
		// Nothing is assumed for a Volume the bind found gone or re-created:
		// it was not placed.
		return retryStale(err)
	}
	r.assume(vol.UID, choice.Pool, request.Bytes)
	return ctrl.Result{}, nil
}

// staleRetry is how soon a Volume is reconciled again after a write found
// that it changed, was deleted or was re-created since the cache read it.
const staleRetry = time.Second

// errGone ends a bind or a condition write whose Volume was deleted, or
// re-created under its name, since the cache read it.
var errGone = errors.New("the Volume is gone or was re-created")

// retryStale turns the end of a reconcile into its result. A write that met
// a Volume gone, re-created or changed since the cache read it is retried
// shortly, once the cache has caught up; any other error is returned.
func retryStale(err error) (ctrl.Result, error) {
	if errors.Is(err, errGone) || apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	}
	return ctrl.Result{}, err
}

// bind places vol on pool:
//   - first the pool label, by an apply guarded by vol's UID; the pool's
//     volumeprovider caches Volumes by it
//   - then status.volumePoolRef and Scheduled=True in one status apply, the
//     commit point the volumeprovider acts on
//
// It writes nothing vol already shows. Whenever the status is written, the
// label apply goes first even if vol shows the label: its UID guard stops a
// bind onto a Volume re-created under vol's name, which the cache has not
// seen. A Volume that is gone or re-created returns errGone.
//
// Both applies are guarded by the resourceVersion vol was read at (the
// status apply by the one the label apply answered with). Placement is
// sticky, and a cache that has not seen a placement yet, with no assumption
// to cover it (after a leader change), would otherwise move it: the guard
// turns that into a conflict, which is retried once the cache shows the
// placement.
func (r *Reconciler) bind(ctx context.Context, vol *storagev1alpha1.Volume, pool string) error {
	condition, changed := scheduled(vol, metav1.ConditionTrue, storagev1alpha1.ReasonScheduled, fmt.Sprintf("placed on volume pool %s", pool))
	placed := !changed && vol.Status.VolumePoolRef != nil && vol.Status.VolumePoolRef.Name == pool
	if placed && vol.Labels[storagev1alpha1.LabelVolumePool] == pool {
		return nil
	}
	label := storageac.Volume(vol.Name, vol.Namespace).
		WithUID(vol.UID).
		WithResourceVersion(vol.ResourceVersion).
		WithLabels(map[string]string{storagev1alpha1.LabelVolumePool: pool})
	if err := r.Apply(ctx, label, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return gone(fmt.Errorf("labelling volume: %w", err))
	}
	if placed {
		return nil
	}
	rv := vol.ResourceVersion
	if label.ResourceVersion != nil {
		rv = *label.ResourceVersion
	}
	status := storageac.Volume(vol.Name, vol.Namespace).
		WithUID(vol.UID).
		WithResourceVersion(rv).
		WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool)).
			WithConditions(condition))
	if err := r.Status().Apply(ctx, status, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return gone(fmt.Errorf("placing volume: %w", err))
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
// conflict, which is returned and retried: the next reconcile, once the
// cache has caught up, sees the placement.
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
		return gone(fmt.Errorf("setting %s condition: %w", storagev1alpha1.ConditionScheduled, err))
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
	// Every Volume, but not a copy of each: they are the cache's own and are only read here.
	vols := &storagev1alpha1.VolumeList{}
	if err := r.List(ctx, vols, client.UnsafeDisableDeepCopy); err != nil {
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

// isGone reports whether an apply guarded by vol's UID failed because the
// Volume was deleted, or re-created under its name, since it was read:
//   - 404
//   - 409 from the UID precondition ("uid mismatch … no existing object was
//     found", or "Precondition failed: UID …")
//   - 422 for an immutable metadata.uid: the apply met a Volume of another UID
//
// Any other 409 is a real conflict, such as a stale resourceVersion, and is
// not a gone Volume.
func isGone(err error) bool {
	var status apierrors.APIStatus
	switch {
	case apierrors.IsNotFound(err):
		return true
	case apierrors.IsConflict(err):
		msg := err.Error()
		return strings.Contains(msg, "uid mismatch") || strings.Contains(msg, "Precondition failed: UID")
	case apierrors.IsInvalid(err) && errors.As(err, &status) && status.Status().Details != nil:
		for _, cause := range status.Status().Details.Causes {
			if cause.Field == "metadata.uid" {
				return true
			}
		}
	}
	return false
}

// gone wraps errGone around an error isGone recognizes, and returns any
// other unchanged.
func gone(err error) error {
	if isGone(err) {
		return fmt.Errorf("%w: %w", errGone, err)
	}
	return err
}

// unplaced finds the Volumes that have no pool yet and are not being deleted.
var unplaced = index.Index{Name: "volumescheduler/unplaced", Of: func(obj client.Object) []string {
	if v, ok := obj.(*storagev1alpha1.Volume); ok && v.Status.VolumePoolRef == nil && v.DeletionTimestamp.IsZero() {
		return []string{"true"}
	}
	return nil
}}

// SetupWithManager registers the volume scheduler with a single worker.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := unplaced.Add(mgr.GetFieldIndexer(), &storagev1alpha1.Volume{}); err != nil {
		return err
	}
	// Any VolumePool change (Ready, classes, capabilities, capacity, labels) may make
	// unplaced Volumes fit.
	toUnplaced := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		vols := &storagev1alpha1.VolumeList{}
		if err := r.List(ctx, vols, unplaced.Is("true")); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range vols.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&vols.Items[i])})
		}
		return reqs
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("volumescheduler").
		For(&storagev1alpha1.Volume{}).
		Watches(&storagev1alpha1.VolumePool{}, toUnplaced).
		// A Volume deleted, or one that stops counting against its pool (it
		// failed), frees its bytes even if its pool never accounted for it,
		// in which case no pool status change would follow.
		Watches(&storagev1alpha1.Volume{}, toUnplaced, builder.WithPredicates(predicate.Funcs{
			CreateFunc: func(event.CreateEvent) bool { return false },
			UpdateFunc: func(e event.UpdateEvent) bool {
				old, oldOK := e.ObjectOld.(*storagev1alpha1.Volume)
				vol, newOK := e.ObjectNew.(*storagev1alpha1.Volume)
				return oldOK && newOK && Counts(old) != Counts(vol)
			},
			DeleteFunc:  func(event.DeleteEvent) bool { return true },
			GenericFunc: func(event.GenericEvent) bool { return false },
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}
