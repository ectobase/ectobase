// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// Reconciler delivers instances placed on Pools from central into this pool
// cluster and keeps the copies in sync. It also reflects what each pool copy
// reports (its host, state, and HostScheduled and Ready conditions) back onto
// the central instance's status, next to Delivered (see CentralStatus). It
// runs in the pool cluster.
type Reconciler struct {
	// Central reads from central's pool-filtered cache and writes to central.
	Central client.Client
	// CentralReader reads central uncached. It is used only to confirm a
	// deletion: absence from the pool-filtered cache is not evidence that an
	// object is gone, since a live object whose pool label is missing or
	// different, or a broker serving the wrong pools, reads as absent there.
	CentralReader client.Reader
	// Pool reads and writes the pool cluster.
	Pool client.Client
	// Pools are the pools this broker serves.
	Pools sets.Set[string]
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// A central that cannot be read is an error, never absence.
	central, err := getOrNil(ctx, r.Central, req.NamespacedName, &runtimev1alpha1.MachineInstance{})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reading central instance: %w", err)
	}
	replica, err := getOrNil(ctx, r.Pool, req.NamespacedName, &runtimev1alpha1.MachineInstance{})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reading pool copy: %w", err)
	}

	var grants Grants
	deliverable := false
	if central != nil {
		if grants, err = r.centralGrants(ctx, central); err != nil {
			return ctrl.Result{}, err
		}
		deliverable = Deliverable(central, grants, r.Pools)
	}

	switch Decide(central, replica, deliverable) {
	case Delete:
		// The cache only suggests the original is gone; a live read decides.
		gone, err := r.originalGone(ctx, replica, &runtimev1alpha1.MachineInstance{})
		if err != nil {
			return ctrl.Result{}, err
		}
		if !gone {
			// Placement is sticky, so a live original the cache does not show
			// has lost its pool label, or this broker serves the wrong pools.
			// Either is misconfiguration, never a reason to delete or update.
			log.FromContext(ctx).Info("keeping the copy: its central original is live but not on a served pool",
				"pools", sets.List(r.Pools))
			return ctrl.Result{}, nil
		}
		// The deletion re-enqueues the instance, so a new incarnation is
		// delivered on the next reconcile.
		return ctrl.Result{}, r.deleteReplica(ctx, replica)
	case Sync:
		return ctrl.Result{}, r.sync(ctx, central, replica, grants)
	default:
		return ctrl.Result{}, nil
	}
}

// centralGrants reads the grants inst names. A grant missing from central is
// left out; Deliverable then refuses a first delivery, and sync prunes its copy
// once a live read of central confirms the grant is gone.
func (r *Reconciler) centralGrants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (Grants, error) {
	grants := Grants{
		Network: map[string]*runtimev1alpha1.NetworkAttachment{},
		Volume:  map[string]*runtimev1alpha1.VolumeAttachment{},
	}
	for _, iface := range inst.Spec.Interfaces {
		na, err := getOrNil(ctx, r.Central, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, &runtimev1alpha1.NetworkAttachment{})
		if err != nil {
			return Grants{}, fmt.Errorf("reading central network attachment %s: %w", iface.AttachmentName, err)
		}
		if na != nil {
			grants.Network[na.Name] = na
		}
	}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va, err := getOrNil(ctx, r.Central, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, &runtimev1alpha1.VolumeAttachment{})
		if err != nil {
			return Grants{}, fmt.Errorf("reading central volume attachment %s: %w", vol.AttachmentName, err)
		}
		if va != nil {
			grants.Volume[va.Name] = va
		}
	}
	return grants, nil
}

// sync delivers inst and its grants into the pool cluster, or brings their
// copies up to date, then writes the broker's status on central: Delivered,
// plus what the pool copy reports. copied is the copy as read before this
// sync, or nil on a first delivery.
func (r *Reconciler) sync(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance, grants Grants) error {
	if err := r.ensureNamespace(ctx, inst.Namespace); err != nil {
		return err
	}

	replica, err := InstanceReplica(inst)
	if err != nil {
		return err
	}
	if err := r.Pool.Apply(ctx, replica, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("delivering instance: %w", err)
	}
	// Apply decodes the response, so the copy's pool-cluster UID is known.
	replicaUID := *replica.UID
	copied = reflectedCopy(copied, replica)

	keepNets, keepVols := sets.New[string](), sets.New[string]()
	for _, na := range grants.Network {
		keepNets.Insert(na.Name)
		if stale, err := r.replaceStaleGrant(ctx, na, &runtimev1alpha1.NetworkAttachment{}); err != nil || stale {
			if err != nil {
				return err
			}
			continue
		}
		obj, status, err := NetworkAttachmentReplica(na, replicaUID)
		if err != nil {
			return err
		}
		if err := r.applyNetworkGrant(ctx, obj, status); err != nil {
			return fmt.Errorf("delivering network attachment %s: %w", na.Name, err)
		}
	}
	for _, va := range grants.Volume {
		keepVols.Insert(va.Name)
		if stale, err := r.replaceStaleGrant(ctx, va, &runtimev1alpha1.VolumeAttachment{}); err != nil || stale {
			if err != nil {
				return err
			}
			continue
		}
		obj, status, err := VolumeAttachmentReplica(va, replicaUID)
		if err != nil {
			return err
		}
		if err := r.applyVolumeGrant(ctx, obj, status); err != nil {
			return fmt.Errorf("delivering volume attachment %s: %w", va.Name, err)
		}
	}
	if err := r.pruneGrants(ctx, inst.Namespace, inst.Name, keepNets, keepVols, r.pruneUnwanted); err != nil {
		return err
	}

	return r.setStatus(ctx, inst, copied)
}

// replaceStaleGrant reads the pool copy of the central grant original into
// copied, and reports whether it is the copy of an earlier incarnation: its
// central-uid label is not the original's UID. Such a copy is never adopted,
// as an instance's copy is not: applying onto it would relabel a copy the
// poollet may still hold by its finalizer, attached under the old id. It is
// deleted instead (guarded by its UID), and nothing is applied while it
// exists. Its deletion, once its finalizers are gone, re-enqueues the
// instance, and the next sync delivers the new incarnation.
func (r *Reconciler) replaceStaleGrant(ctx context.Context, original, copied client.Object) (bool, error) {
	if err := r.Pool.Get(ctx, client.ObjectKeyFromObject(original), copied); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("reading the copy of %s: %w", original.GetName(), err)
	}
	if copied.GetLabels()[runtimev1alpha1.LabelCentralUID] == string(original.GetUID()) {
		return false, nil
	}
	if copied.GetDeletionTimestamp().IsZero() {
		if err := deleteExact(ctx, r.Pool, copied); err != nil {
			return false, err
		}
	}
	return true, nil
}

// applyNetworkGrant applies a NetworkAttachment copy, then its status. The
// status apply targets the copy just applied: its UID guards against
// re-creating the copy should it be deleted in between.
func (r *Reconciler) applyNetworkGrant(ctx context.Context, obj, status *runtimeac.NetworkAttachmentApplyConfiguration) error {
	if err := r.applyCopy(ctx, obj); err != nil {
		return err
	}
	return r.applyCopyStatus(ctx, status.WithUID(*obj.UID))
}

// applyVolumeGrant is applyNetworkGrant for a VolumeAttachment copy.
func (r *Reconciler) applyVolumeGrant(ctx context.Context, obj, status *runtimeac.VolumeAttachmentApplyConfiguration) error {
	if err := r.applyCopy(ctx, obj); err != nil {
		return err
	}
	return r.applyCopyStatus(ctx, status.WithUID(*obj.UID))
}

func (r *Reconciler) applyCopy(ctx context.Context, obj runtime.ApplyConfiguration) error {
	return r.Pool.Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership)
}

func (r *Reconciler) applyCopyStatus(ctx context.Context, status runtime.ApplyConfiguration) error {
	return r.Pool.Status().Apply(ctx, status, client.FieldOwner(FieldManager), client.ForceOwnership)
}

// pruneGrants hands prune the copies of grants that belong to the instance
// but are not in the keep sets, with an empty object of the copy's kind to
// read its central original into.
func (r *Reconciler) pruneGrants(ctx context.Context, namespace, instance string, keepNets, keepVols sets.Set[string],
	prune func(ctx context.Context, copied, original client.Object) error) error {
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.Pool.List(ctx, nets, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing network attachment copies: %w", err)
	}
	for i := range nets.Items {
		na := &nets.Items[i]
		if na.Spec.InstanceName == instance && !keepNets.Has(na.Name) {
			if err := prune(ctx, na, &runtimev1alpha1.NetworkAttachment{}); err != nil {
				return err
			}
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.Pool.List(ctx, vols, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing volume attachment copies: %w", err)
	}
	for i := range vols.Items {
		va := &vols.Items[i]
		if va.Spec.InstanceName == instance && !keepVols.Has(va.Name) {
			if err := prune(ctx, va, &runtimev1alpha1.VolumeAttachment{}); err != nil {
				return err
			}
		}
	}
	return nil
}

// pruneUnwanted deletes the copy of a grant the central instance no longer
// shows, but only once a live read of central shows the grant's original gone
// or replaced. A live original missing from the cache has lost its pool label,
// which is misconfiguration, not deletion: its copy is kept.
func (r *Reconciler) pruneUnwanted(ctx context.Context, copied, original client.Object) error {
	gone, err := r.originalGone(ctx, copied, original)
	if err != nil {
		return err
	}
	if !gone {
		log.FromContext(ctx).Info("keeping a grant copy: its central original is live but not on a served pool",
			"grant", copied.GetName(), "pools", sets.List(r.Pools))
		return nil
	}
	return deleteExact(ctx, r.Pool, copied)
}

// originalGone reads the central original of copied live, bypassing the
// pool-filtered cache, into original, and reports whether it is gone or
// replaced by a new incarnation. A failed read is an error, never evidence.
func (r *Reconciler) originalGone(ctx context.Context, copied, original client.Object) (bool, error) {
	var live types.UID
	err := r.CentralReader.Get(ctx, client.ObjectKeyFromObject(copied), original)
	switch {
	case err == nil:
		live = original.GetUID()
	case !apierrors.IsNotFound(err):
		return false, fmt.Errorf("confirming the central original of %s is gone: %w", copied.GetName(), err)
	}
	return Superseded(copied, live), nil
}

// deleteReplica removes an instance's copy, whose central original a live
// read has shown gone or replaced, and its grants' copies. The grant copies
// are owned by the instance's copy, so they go with it whatever their central
// originals look like: the pool cluster's garbage collector would remove them
// too, and deleting them here does not depend on it.
func (r *Reconciler) deleteReplica(ctx context.Context, replica *runtimev1alpha1.MachineInstance) error {
	deleteCopy := func(ctx context.Context, copied, _ client.Object) error {
		return deleteExact(ctx, r.Pool, copied)
	}
	if err := r.pruneGrants(ctx, replica.Namespace, replica.Name, sets.New[string](), sets.New[string](), deleteCopy); err != nil {
		return err
	}
	return deleteExact(ctx, r.Pool, replica)
}

func (r *Reconciler) ensureNamespace(ctx context.Context, name string) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := r.Pool.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating namespace %s: %w", name, err)
	}
	return nil
}

// setStatus applies the status the broker owns on the central instance (see
// CentralStatus), guarded by the instance's UID and resourceVersion. It
// writes nothing when central already shows it.
//
// inst comes from the central cache, which can lag behind the broker's own
// last write. An apply computed from it would carry over conditions central
// no longer shows that way, or leave out one the cache does not show yet,
// removing it. The resourceVersion guard refuses such an apply, and the
// status is then computed again from a live read of central.
func (r *Reconciler) setStatus(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance) error {
	err := r.applyStatus(ctx, inst, copied)
	if !isStale(err) {
		return ignoreGone(err)
	}
	live := &runtimev1alpha1.MachineInstance{}
	if err := r.CentralReader.Get(ctx, client.ObjectKeyFromObject(inst), live); err != nil {
		if apierrors.IsNotFound(err) {
			return nil // the instance is gone; its deletion re-enqueues it
		}
		return fmt.Errorf("reading the central instance live: %w", err)
	}
	if live.UID != inst.UID {
		return nil // a new incarnation; its own events enqueue it
	}
	return ignoreGone(r.applyStatus(ctx, live, copied))
}

func (r *Reconciler) applyStatus(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance) error {
	obj := CentralStatus(inst, copied, metav1.Now())
	if obj == nil {
		return nil
	}
	return r.Central.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership)
}

// optimisticLockMsg is the apiserver's message for a write guarded by a
// resourceVersion that is no longer the object's.
const optimisticLockMsg = "the object has been modified"

// isStale reports whether a write guarded by a resourceVersion failed
// because the object changed since it was read.
func isStale(err error) bool {
	return apierrors.IsConflict(err) && strings.Contains(err.Error(), optimisticLockMsg)
}

// ignoreGone drops the error of a write whose object is gone: the UID
// precondition answers 409 (or 404) instead of creating an orphan.
func ignoreGone(err error) error {
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil // the object's deletion re-enqueues it
	}
	return err
}

func getOrNil[T client.Object](ctx context.Context, c client.Reader, key client.ObjectKey, obj T) (T, error) {
	var zero T
	if err := c.Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return zero, nil
		}
		return zero, err
	}
	return obj, nil
}

// deleteExact deletes obj only if it is still the object that was read.
func deleteExact(ctx context.Context, c client.Client, obj client.Object) error {
	uid := obj.GetUID()
	err := c.Delete(ctx, obj, client.Preconditions{UID: &uid})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("deleting %s: %w", obj.GetName(), err)
	}
	return nil
}

// SetupWithManager registers the broker with the pool cluster's manager,
// watching central through centralCluster and the copies in the pool cluster.
// Every watch is a source.Kind, a syncing source: the controller starts no
// worker before all of them, central's included, have synced.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, centralCluster cluster.Cluster) error {
	byName := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, inst *runtimev1alpha1.MachineInstance) []reconcile.Request {
		return instanceRequest(inst.Namespace, inst.Name)
	})
	byNetworkInstance := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, na *runtimev1alpha1.NetworkAttachment) []reconcile.Request {
		return instanceRequest(na.Namespace, na.Spec.InstanceName)
	})
	byVolumeInstance := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, va *runtimev1alpha1.VolumeAttachment) []reconcile.Request {
		return instanceRequest(va.Namespace, va.Spec.InstanceName)
	})

	b := ctrl.NewControllerManagedBy(mgr).Named("broker")
	for _, c := range []cache.Cache{centralCluster.GetCache(), mgr.GetCache()} {
		b = b.
			WatchesRawSource(source.Kind(c, &runtimev1alpha1.MachineInstance{}, byName)).
			WatchesRawSource(source.Kind(c, &runtimev1alpha1.NetworkAttachment{}, byNetworkInstance)).
			WatchesRawSource(source.Kind(c, &runtimev1alpha1.VolumeAttachment{}, byVolumeInstance))
	}
	return b.Complete(r)
}

func instanceRequest(namespace, name string) []reconcile.Request {
	if name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: namespace, Name: name}}}
}
