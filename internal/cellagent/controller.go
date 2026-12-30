// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellagent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/guestactivation"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/startqueue"
)

// Reconciler delivers central's instances on CellName into this cell and keeps the
// copies in sync: the assignments with their grants, and the places that a move holds
// (RoleReservation), which have no grants. What the cell runs under an assignment is
// its own, and no copy of anything. It reflects onto central's instance what the cell
// says of it (see AssignmentStatus and PlaceStatus). It runs in the pool cluster.
//
// In central it writes its instances' status and its grants' finalizer.
type Reconciler struct {
	// Central reads from central's pool-filtered cache and writes to central.
	Central client.Client
	// CentralReader reads central uncached. It confirms a deletion: absence
	// from the pool-filtered cache is not evidence that an object is gone,
	// since a live object whose pool label is missing or different, or a
	// cell agent serving the wrong pools, reads as absent there. Dropping the
	// cell agent's finalizer re-reads a grant through it too, when the patch
	// finds the grant changed (see applyutil.DropFinalizer).
	CentralReader client.Reader
	// Pool reads and writes the pool cluster.
	Pool client.Client
	// PoolReader reads the pool cluster uncached. It confirms that a grant
	// copy is gone before the central grant's finalizer is dropped: the
	// cache can lag behind the copy's deletion, and dropping the finalizer
	// too early would let central hand the grant's resource to another
	// holder while this pool still uses it. SetupWithManager defaults it to
	// the manager's.
	PoolReader client.Reader
	// CellName is the ComputeCell this cell agent serves.
	CellName string
	// Refusals are the copies whose delivery the cell refused for changing a
	// bound copy's frozen fields: each is backed off, reported
	// (DeliveryHealthy) and counted, and its deletion, its grant copies and
	// its status reflection go on. Nil: none is tracked, each is retried as
	// any failure is.
	Refusals *DeliveryRefusals
	// Config reads the cell's configuration (cellconfig.Reader.Get). While
	// its restore marker is Establishing the cell agent neither delivers nor
	// reflects (cell allocation and fencing design §4.17): nothing moves
	// between central and the cell until every record is behind the restore
	// barrier. Nil, or a cell without a configuration, holds nothing back.
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)
	// ListHost returns once central's list of the cell's hosts is as new as the host now
	// (HealthReporter.ListHost). It is called before central is told that an assignment
	// runs on another host. Nil: nobody waits for the list.
	ListHost func(ctx context.Context, name string) error
}

// restoreWait is how soon an instance is looked at again while the cell's
// restore barrier is being established.
const restoreWait = 5 * time.Second

// restoring is how long to wait while the barrier of the cell's configuration is being
// established, 0 if it is not.
func restoring(ctx context.Context, config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)) (time.Duration, error) {
	if config == nil {
		return 0, nil
	}
	cfg, err := config(ctx)
	switch {
	case errors.Is(err, cellconfig.ErrMissing):
	case err != nil:
		return 0, err
	case cfg.Restore != nil && cfg.Restore.Phase == runtimev1alpha1.CellRestoreEstablishing:
		return restoreWait, nil
	}
	return 0, nil
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if wait, err := restoring(ctx, r.Config); err != nil || wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, err
	}
	wait, err := r.deliver(ctx, req)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.releaseCentralGrants(ctx, req.Namespace, req.Name); err != nil {
		return ctrl.Result{}, err
	}
	r.Refusals.Reconciled(req.NamespacedName)
	return ctrl.Result{RequeueAfter: wait}, nil
}

// deliver delivers the central instance named by req, keeps its copy in
// sync, or deletes the copy (see Decide). It returns how long a copy whose
// delivery the cell refused is backed off (Refusals), 0 otherwise.
func (r *Reconciler) deliver(ctx context.Context, req ctrl.Request) (time.Duration, error) {
	// A central that cannot be read is an error, never absence.
	central, err := getOrNil(ctx, r.Central, req.NamespacedName, &runtimev1alpha1.MachineInstance{})
	if err != nil {
		return 0, fmt.Errorf("reading central instance: %w", err)
	}
	replica, err := getOrNil(ctx, r.Pool, req.NamespacedName, &runtimev1alpha1.MachineInstance{})
	if err != nil {
		return 0, fmt.Errorf("reading pool copy: %w", err)
	}
	if central == nil && replica == nil {
		// Nothing is left to deliver: a refusal of it is over (B7.4b
		// review, minor 6). The copies of an assignment's grants may outlast it.
		r.Refusals.Delivered(req.NamespacedName)
		return 0, r.pruneBaseGrants(ctx, req.NamespacedName)
	}
	if replica != nil && replica.Spec.AssignmentRef != nil {
		// The cell's own, whatever central has under its name: that one is
		// delivered once the execution is gone.
		if central != nil {
			log.FromContext(ctx).Info("not delivering an instance: the cell runs an execution under its name", "assignment", assignmentOf(replica))
		}
		return 0, nil
	}
	if isAssignment(replica) || replica == nil && isAssignment(central) {
		return r.deliverAssignment(ctx, req.NamespacedName, central, replica)
	}

	switch Decide(central, replica, central != nil && placedOn(central, r.CellName)) {
	case Delete:
		// The cache only suggests the original is gone, or going; a live read
		// decides.
		released, err := r.originalReleased(ctx, replica, &runtimev1alpha1.MachineInstance{})
		if err != nil {
			return 0, err
		}
		if !released {
			// Placement is sticky, so a live original the cache does not show
			// has lost its pool label, or this cell agent serves the wrong pools.
			// Either is misconfiguration, never a reason to delete or update.
			log.FromContext(ctx).Info("keeping the copy: its central original is live but not on the served cell",
				"cell", r.CellName)
			return 0, nil
		}
		// The deletion re-enqueues the instance, so a new incarnation is
		// delivered on the next reconcile. A refused delivery of the copy
		// never holds its deletion back.
		r.Refusals.Delivered(req.NamespacedName)
		if err := deleteExact(ctx, r.Pool, replica); err != nil {
			return 0, err
		}
		if central != nil && string(central.UID) == replica.Labels[runtimev1alpha1.LabelCentralUID] {
			// Until the copy is gone, central is told of it as before: which
			// host still has to let go, and whether that host is lost.
			return 0, r.setStatus(ctx, central, replica)
		}
		return 0, nil
	case Sync:
		return r.syncPlace(ctx, central, replica)
	default:
		return 0, nil
	}
}

// centralGrants reads the grants that the assignment inst names and that name
// it in turn. A missing grant or one of another assignment blocks delivery and
// activation. A copy is pruned only once a live read confirms its release.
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
		if na != nil && belongsTo(na, inst) {
			grants.Network[na.Name] = na
		}
	}
	for _, vol := range inst.Spec.Volumes {
		va, err := getOrNil(ctx, r.Central, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, &runtimev1alpha1.VolumeAttachment{})
		if err != nil {
			return Grants{}, fmt.Errorf("reading central volume attachment %s: %w", vol.AttachmentName, err)
		}
		if va != nil && belongsTo(va, inst) {
			grants.Volume[va.Name] = va
		}
	}
	return grants, nil
}

// syncPlace delivers inst, which holds a place in the cell, or brings its copy up to
// date, then writes on central what the cell says of it. copied is the copy as read
// before, or nil on a first delivery. A delivery that the cell refuses for changing a
// bound copy's frozen fields (B-frozen, cell allocation and fencing design §4.16) is
// recorded in Refusals and backed off: the copy stays as it is, and is still
// reflected. It returns how long the copy is backed off.
func (r *Reconciler) syncPlace(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance) (time.Duration, error) {
	key := client.ObjectKeyFromObject(inst)
	wait, backingOff := r.Refusals.BackingOff(key, inst.Generation)
	if backingOff && copied != nil {
		return wait, r.setStatus(ctx, inst, copied)
	}
	replica, err := InstanceReplica(inst)
	if err != nil {
		return 0, err
	}
	err = r.Pool.Apply(ctx, replica, client.FieldOwner(FieldManager), client.ForceOwnership)
	if fields, frozen := FrozenFields(err); frozen && copied != nil {
		wait = r.Refusals.Refused(key, inst.Generation, fields)
		log.FromContext(ctx).Error(err, "the cell refuses the delivery: it changes a bound copy's frozen fields; backing off", "fields", fields, "retryIn", wait)
		return wait, r.setStatus(ctx, inst, copied)
	}
	if err != nil {
		return 0, fmt.Errorf("delivering instance: %w", err)
	}
	r.Refusals.Delivered(key)
	return 0, r.setStatus(ctx, inst, reflectedCopy(copied, replica))
}

// A stale copy blocks delivery until its replacement arrives. Its deletion
// usually brings the next pass, even if it belongs to an earlier assignment.
type grantDelivery struct {
	stale bool
	retry time.Duration
}

// deliverGrants applies the grants of the assignment whose copy has replicaUID.
// A copy that names another instance enqueues that instance when it goes,
// so this assignment must also retry on its own.
func (r *Reconciler) deliverGrants(ctx context.Context, grants Grants, replicaUID types.UID) (grantDelivery, error) {
	var delivery grantDelivery
	deliverable := func(original, copied client.Object) (bool, error) {
		if !original.GetDeletionTimestamp().IsZero() {
			return false, nil // releaseCentralGrants deletes its copy
		}
		if stale, err := r.replaceStaleGrant(ctx, original, copied, replicaUID); err != nil {
			return false, err
		} else if stale {
			delivery.stale = true
			want, _ := grantInstance(original)
			have, _ := grantInstance(copied)
			if have != want {
				delivery.retry = assignmentRetry
			}
			return false, nil
		}
		return r.holdCentralGrant(ctx, original)
	}
	for _, na := range grants.Network {
		grantCopy := &runtimev1alpha1.NetworkAttachment{}
		if deliver, err := deliverable(na, grantCopy); err != nil {
			return grantDelivery{}, err
		} else if !deliver {
			continue
		}
		if err := r.applyNetworkGrant(ctx, na, grantCopy, replicaUID); err != nil {
			return grantDelivery{}, fmt.Errorf("delivering network attachment %s: %w", na.Name, err)
		}
	}
	for _, va := range grants.Volume {
		grantCopy := &runtimev1alpha1.VolumeAttachment{}
		if deliver, err := deliverable(va, grantCopy); err != nil {
			return grantDelivery{}, err
		} else if !deliver {
			continue
		}
		if err := r.applyVolumeGrant(ctx, va, grantCopy, replicaUID); err != nil {
			return grantDelivery{}, fmt.Errorf("delivering volume attachment %s: %w", va.Name, err)
		}
	}
	return delivery, nil
}

// holdCentralGrant puts the cell agent's finalizer on a central grant before its
// copy is applied, by a server-side apply guarded by the grant's UID. The
// finalizer keeps the central grant, and with it the resource it grants (a
// Volume's attachment, a network's address), until its copy is gone from the
// pool cluster (see releaseCentralGrant): central never hands the resource to
// another holder while this pool may still use it. It reports false, and
// nothing is delivered, when the grant is gone.
func (r *Reconciler) holdCentralGrant(ctx context.Context, original client.Object) (bool, error) {
	if controllerutil.ContainsFinalizer(original, runtimev1alpha1.FinalizerCellAgent) {
		return true, nil
	}
	apply, err := centralGrantHold(original)
	if err != nil {
		return false, err
	}
	if err := r.Central.Apply(ctx, apply, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			return false, nil // gone, or changed since it was read; its event re-enqueues the instance
		}
		return false, fmt.Errorf("holding central grant %s: %w", original.GetName(), err)
	}
	controllerutil.AddFinalizer(original, runtimev1alpha1.FinalizerCellAgent)
	return true, nil
}

// centralGrantHold is the apply that puts the cell agent's finalizer on a
// central grant, guarded by its UID and the resourceVersion the grant was
// read at: a grant that started being deleted since the cache read it must
// never be held again (recovery spec §8). The apiserver already refuses a
// new finalizer on an object being deleted (422, Forbidden), so the
// resourceVersion guard is defence in depth: it also refuses a hold on a
// grant changed in any other way since the read. The finalizer is the only
// field the cell agent applies on central grants. It is dropped by
// applyutil.DropFinalizer, never by an apply (see releaseCentralGrant).
func centralGrantHold(grant client.Object) (runtime.ApplyConfiguration, error) {
	finalizers := []string{runtimev1alpha1.FinalizerCellAgent}
	rv := grant.GetResourceVersion()
	switch g := grant.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		ac := runtimeac.NetworkAttachment(g.Name, g.Namespace).WithUID(g.UID).WithFinalizers(finalizers...)
		if rv != "" {
			ac.WithResourceVersion(rv)
		}
		return ac, nil
	case *runtimev1alpha1.VolumeAttachment:
		ac := runtimeac.VolumeAttachment(g.Name, g.Namespace).WithUID(g.UID).WithFinalizers(finalizers...)
		if rv != "" {
			ac.WithResourceVersion(rv)
		}
		return ac, nil
	default:
		return nil, fmt.Errorf("the cell agent puts no finalizer on %T", grant)
	}
}

// releaseCentralGrants lets go of the central grants of the instance named
// instance that are being deleted: each one's copy is deleted, and once the
// pool cluster no longer has it, the cell agent's finalizer is dropped from the
// grant (see releaseCentralGrant). A volume grant's copy is held by the
// cell agent's own finalizer until the cell let go of it (settleVolumeCopies). It runs
// on every reconcile, whatever became of the instance: its grants may
// outlive it.
func (r *Reconciler) releaseCentralGrants(ctx context.Context, namespace, instance string) error {
	if err := r.settleVolumeCopies(ctx, namespace, instance); err != nil {
		return err
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.Central.List(ctx, nets, client.InNamespace(namespace), index.InstanceName.Is(instance)); err != nil {
		return fmt.Errorf("listing central network attachments: %w", err)
	}
	for i := range nets.Items {
		if na := &nets.Items[i]; !na.DeletionTimestamp.IsZero() {
			if err := r.releaseCentralGrant(ctx, na, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.NetworkAttachment{}); err != nil {
				return err
			}
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.Central.List(ctx, vols, client.InNamespace(namespace), index.InstanceName.Is(instance)); err != nil {
		return fmt.Errorf("listing central volume attachments: %w", err)
	}
	for i := range vols.Items {
		if va := &vols.Items[i]; !va.DeletionTimestamp.IsZero() {
			if err := r.releaseCentralGrant(ctx, va, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.VolumeAttachment{}); err != nil {
				return err
			}
		}
	}
	return nil
}

// releaseCentralGrant releases original, a central grant being deleted.
// copied and live are empty objects of its kind, to read its copy and,
// live, the grant itself into.
//
// Its copy, as an uncached read of the pool cluster shows it, is deleted
// (UID precondition) once a live read of central confirms the grant is
// being deleted, gone or replaced (see originalReleased), and the cell let go
// of it (deleteGrantCopy). Its deletion re-enqueues the instance. Only once
// the uncached read shows no copy of this grant (NotFound, or a copy of
// another incarnation, which is never adopted) is the cell agent's finalizer
// dropped, which lets central release the grant: only that entry goes (see applyutil.DropFinalizer), so the
// foregroundDeletion or orphan finalizer of the grant's deletion stays. A
// grant this cell agent never delivered carries no finalizer, and nothing waits
// for it.
func (r *Reconciler) releaseCentralGrant(ctx context.Context, original, copied, live client.Object) error {
	err := r.PoolReader.Get(ctx, client.ObjectKeyFromObject(original), copied)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return fmt.Errorf("reading the copy of %s: %w", original.GetName(), err)
	case copied.GetLabels()[runtimev1alpha1.LabelCentralUID] == string(original.GetUID()):
		if copied.GetDeletionTimestamp().IsZero() {
			released, err := r.originalReleased(ctx, copied, live)
			if err != nil {
				return err
			}
			if !released {
				log.FromContext(ctx).Info("keeping a grant copy: its central original is live", "grant", copied.GetName())
				return nil
			}
			if err := r.deleteGrantCopy(ctx, copied); err != nil {
				return err
			}
		}
		return nil // the copy's deletion re-enqueues the instance
	}
	if !controllerutil.ContainsFinalizer(original, runtimev1alpha1.FinalizerCellAgent) {
		return nil
	}
	if err := applyutil.DropFinalizer(ctx, r.Central, r.CentralReader, original, runtimev1alpha1.FinalizerCellAgent); err != nil {
		return fmt.Errorf("releasing central grant %s: %w", original.GetName(), err)
	}
	return nil
}

// settleVolumeCopies ends the cell agent's hold on the volume grant copies of the
// assignment named instance that are being deleted and that nothing else holds. Whoever
// deleted one: the cell may still hold something of it, and then it stays (cellLetGo).
//
// The cache suffices: a copy being deleted gains no finalizer.
func (r *Reconciler) settleVolumeCopies(ctx context.Context, namespace, instance string) error {
	copies := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.Pool.List(ctx, copies, client.InNamespace(namespace), index.InstanceName.Is(instance)); err != nil {
		return fmt.Errorf("listing volume attachment copies: %w", err)
	}
	for i := range copies.Items {
		va := &copies.Items[i]
		if va.DeletionTimestamp.IsZero() || assignmentOf(va) != nil ||
			!controllerutil.ContainsFinalizer(va, runtimev1alpha1.FinalizerCellAgent) || heldBeyondCellAgent(va) {
			continue
		}
		if free, err := r.cellLetGo(ctx, va); err != nil {
			return err
		} else if !free {
			continue
		}
		if err := applyutil.DropFinalizer(ctx, r.Pool, r.PoolReader, va, runtimev1alpha1.FinalizerCellAgent); err != nil {
			return fmt.Errorf("releasing the copy %s: %w", va.Name, err)
		}
	}
	return nil
}

// replaceStaleGrant reads the pool copy into copied and reports whether to skip
// the apply. A copy with another central UID can be newer than the cache. Only
// a live read can show that its original has been released. A copy of a released
// grant, or one controlled by an earlier copy of the assignment than owner,
// is never adopted, nor re-owned, but deleted (guarded by its UID) once the cell let go
// of it. Its deletion enqueues the assignment it names. The next sync delivers the new
// incarnation. The grant of an execution that has the name is the cell's own, and left
// alone.
func (r *Reconciler) replaceStaleGrant(ctx context.Context, original, copied client.Object, owner types.UID) (bool, error) {
	if err := r.Pool.Get(ctx, client.ObjectKeyFromObject(original), copied); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("reading the copy of %s: %w", original.GetName(), err)
	}
	if assignmentOf(copied) != nil || !copied.GetDeletionTimestamp().IsZero() {
		return true, nil
	}
	if copied.GetLabels()[runtimev1alpha1.LabelCentralUID] == string(original.GetUID()) {
		if c := metav1.GetControllerOfNoCopy(copied); c == nil || c.UID == owner {
			return false, nil
		}
	} else {
		// The cached grant is still needed for the activation check.
		live := original.DeepCopyObject().(client.Object)
		if released, err := r.originalReleased(ctx, copied, live); err != nil || !released {
			return true, err
		}
	}
	return true, r.deleteGrantCopy(ctx, copied)
}

func (r *Reconciler) applyNetworkGrant(ctx context.Context, na, copied *runtimev1alpha1.NetworkAttachment, owner types.UID) error {
	changes := networkGrantChanges(na, copied, owner)
	if changes == (grantChanges{}) {
		return nil
	}
	obj, status, err := NetworkAttachmentReplica(na, owner)
	if err != nil {
		return err
	}
	if copied.UID != "" {
		obj.WithUID(copied.UID)
	}
	return changes.apply(ctx, r.Pool, obj, func() runtime.ApplyConfiguration { return status.WithUID(*obj.UID) })
}

func (r *Reconciler) applyVolumeGrant(ctx context.Context, va, copied *runtimev1alpha1.VolumeAttachment, owner types.UID) error {
	changes := volumeGrantChanges(va, copied, owner)
	if changes == (grantChanges{}) {
		return nil
	}
	obj, status, err := VolumeAttachmentReplica(va, owner)
	if err != nil {
		return err
	}
	if copied.UID != "" {
		obj.WithUID(copied.UID)
	}
	return changes.apply(ctx, r.Pool, obj, func() runtime.ApplyConfiguration { return status.WithUID(*obj.UID) })
}

// With only a status change, the UID comes from the copy that deliverable
// read. Otherwise the server returns the UID on the main apply. Build the
// status apply last so a replacement can never receive another copy's status.
func (changes grantChanges) apply(ctx context.Context, pool client.Client, obj runtime.ApplyConfiguration, status func() runtime.ApplyConfiguration) error {
	if changes.main {
		if err := pool.Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return err
		}
	}
	if changes.status {
		return pool.Status().Apply(ctx, status(), client.FieldOwner(FieldManager), client.ForceOwnership)
	}
	return nil
}

// pruneGrants hands prune the copies of grants that belong to the instance
// but are not in the keep sets, with an empty object of the copy's kind to
// read its central original into. The grants of an execution are not copies,
// and never handed to it.
func (r *Reconciler) pruneGrants(ctx context.Context, namespace, instance string, keepNets, keepVols sets.Set[string],
	prune func(ctx context.Context, copied, original client.Object) error) error {
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.Pool.List(ctx, nets, client.InNamespace(namespace), index.InstanceName.Is(instance)); err != nil {
		return fmt.Errorf("listing network attachment copies: %w", err)
	}
	for i := range nets.Items {
		na := &nets.Items[i]
		if !keepNets.Has(na.Name) && assignmentOf(na) == nil {
			if err := prune(ctx, na, &runtimev1alpha1.NetworkAttachment{}); err != nil {
				return err
			}
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.Pool.List(ctx, vols, client.InNamespace(namespace), index.InstanceName.Is(instance)); err != nil {
		return fmt.Errorf("listing volume attachment copies: %w", err)
	}
	for i := range vols.Items {
		va := &vols.Items[i]
		if !keepVols.Has(va.Name) && assignmentOf(va) == nil {
			if err := prune(ctx, va, &runtimev1alpha1.VolumeAttachment{}); err != nil {
				return err
			}
		}
	}
	return nil
}

// pruneUnwanted deletes the copy of a grant the central instance no longer
// shows, but only once a live read of central shows the grant's original
// being deleted, gone or replaced (see originalReleased). A live original missing
// from the cache has lost its pool label, which is misconfiguration, not
// deletion: its copy is kept.
func (r *Reconciler) pruneUnwanted(ctx context.Context, copied, original client.Object) error {
	released, err := r.originalReleased(ctx, copied, original)
	if err != nil {
		return err
	}
	if !released {
		log.FromContext(ctx).Info("keeping a grant copy: its central original is live but not on the served cell",
			"grant", copied.GetName(), "cell", r.CellName)
		return nil
	}
	return r.deleteGrantCopy(ctx, copied)
}

// originalReleased is originalGone for a copy that also goes while its original
// is being deleted, which waits for it: a grant's is held by the cell agent's
// finalizer until the copy is gone (see releaseCentralGrant), an instance's by
// the instance controller's until its grants are (FinalizerGrants).
func (r *Reconciler) originalReleased(ctx context.Context, copied, original client.Object) (bool, error) {
	gone, err := r.originalGone(ctx, copied, original)
	if err != nil || gone {
		return gone, err
	}
	return !original.GetDeletionTimestamp().IsZero(), nil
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

// setStatus applies the status the cell agent owns on the central instance (see
// AssignmentStatus and PlaceStatus), guarded by the instance's UID and resourceVersion. It
// writes nothing when central already shows it.
//
// inst comes from the central cache, which can lag behind the cell agent's own
// last write. An apply computed from it would carry over conditions central
// no longer shows that way, or leave out one the cache does not show yet,
// removing it. The resourceVersion guard refuses such an apply, and the
// status is then computed again from a live read of central.
func (r *Reconciler) setStatus(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance) error {
	return r.reportDelivery(ctx, inst, copied, "")
}

func (r *Reconciler) reportDelivery(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance, waiting string) error {
	err := r.applyStatus(ctx, inst, copied, waiting)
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
	if isAssignment(inst) && live.Generation != inst.Generation {
		return err // the newer assignment may name different grants
	}
	return ignoreGone(r.applyStatus(ctx, live, copied, waiting))
}

func (r *Reconciler) applyStatus(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance, waiting string) error {
	runs := copied
	if isAssignment(inst) && copied != nil {
		var err error
		if runs, err = r.execution(ctx, copied); err != nil {
			return err
		}
	}
	facts, currentHost, err := r.hostFacts(ctx, inst, runs)
	if err != nil {
		return err
	}
	var obj *runtimeac.MachineInstanceApplyConfiguration
	if isAssignment(inst) {
		if host := newHost(inst, copied, facts); host != "" && r.ListHost != nil {
			if err := r.ListHost(ctx, host); err != nil {
				return err
			}
		}
		obj = AssignmentStatus(inst, copied, runs, facts, waiting, metav1.Now())
	} else {
		obj = PlaceStatus(inst, copied, facts, metav1.Now())
	}
	rv, err := applyutil.InstanceStatus(ctx, r.Central.Status(), FieldManager, inst, obj)
	if err != nil {
		return err
	}
	if isAssignment(inst) {
		var report *runtimev1alpha1.InstanceGuestActivation
		if currentHost && waiting == "" {
			report = guestReport(inst, copied, runs)
		}
		guestactivation.Publish(ctx, r.Central.Status(), inst, rv, report)
	}
	return nil
}

// newHost is the host that an assignment's status names from now on and central does not show
// for inst yet, "" for none: of the execution that copied records, and of facts.
func newHost(inst, copied *runtimev1alpha1.MachineInstance, facts *HostFacts) string {
	differs := func(ref, shown *runtimev1alpha1.HostReference) bool {
		return ref != nil && (shown == nil || *shown != *ref)
	}
	if facts != nil && differs(facts.Ref, inst.Status.HostRef) {
		return facts.Ref.Name
	}
	if copied == nil || copied.Status.Execution == nil {
		return ""
	}
	var shown *runtimev1alpha1.HostReference
	if e := inst.Status.Execution; e != nil {
		shown = e.HostRef
	}
	if ref := copied.Status.Execution.HostRef; differs(ref, shown) {
		return ref.Name
	}
	return ""
}

// hostFacts returns the facts of the Host the copy copied is bound to, from
// the pool cluster's cache, or nil, keeping central's last reflection on
// inst, while the copy is unknown or unbound.
//
// A Host that is not found keeps inst's last reflection of its capability,
// group and addresses, and of the host they are of, and drains no more. Its
// addresses stay because a lost host must stay fenceable: a HostLost Fence
// fences them. Decision: a Host
// that is gone drains nothing; its instances are a matter for recovery, not
// for a drain's migration, which needs the source host, so central must not
// count them as a drain still to do.
// The second result says whether the bound host can still report
// observations. A lost host retains its addresses for fencing alone.
func (r *Reconciler) hostFacts(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance) (*HostFacts, bool, error) {
	if copied == nil || copied.Spec.HostRef == nil {
		return nil, false, nil
	}
	h := &runtimev1alpha1.Host{}
	if err := r.Pool.Get(ctx, client.ObjectKey{Name: copied.Spec.HostRef.Name}, h); err != nil {
		if apierrors.IsNotFound(err) {
			return &HostFacts{
				Capabilities: inst.Status.HostCapabilities, MigrationGroup: inst.Status.HostMigrationGroup,
				Addresses: inst.Status.HostAddresses, Ref: inst.Status.HostRef,
			}, false, nil
		}
		return nil, false, fmt.Errorf("reading host %s: %w", copied.Spec.HostRef.Name, err)
	}
	facts := FactsOf(h)
	facts.Ref = copied.Spec.HostRef
	return facts, h.DeletionTimestamp.IsZero() && !hosteligibility.Over(h, *facts.Ref) && !hosteligibility.Lost(h), nil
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

// SetupWithManager registers the cell agent with the pool cluster's manager,
// watching central through centralCluster and the copies in the pool cluster.
// Every watch is a source.Kind, a syncing source: the controller starts no
// worker before all of them, central's included, have synced.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, centralCluster cluster.Cluster) error {
	if r.PoolReader == nil {
		r.PoolReader = mgr.GetAPIReader()
	}
	if err := addInstanceNames(centralCluster.GetFieldIndexer(), mgr.GetFieldIndexer()); err != nil {
		return err
	}
	if err := index.Host.Add(mgr.GetFieldIndexer(), &runtimev1alpha1.MachineInstance{}); err != nil {
		return err
	}
	byName := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, inst *runtimev1alpha1.MachineInstance) []reconcile.Request {
		return requests(inst, inst.Name)
	})
	byNetworkInstance := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, na *runtimev1alpha1.NetworkAttachment) []reconcile.Request {
		return requests(na, na.Spec.InstanceName)
	})
	byVolumeInstance := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, va *runtimev1alpha1.VolumeAttachment) []reconcile.Request {
		return requests(va, va.Spec.InstanceName)
	})

	b := ctrl.NewControllerManagedBy(mgr).Named("cell-agent")
	for _, c := range []cache.Cache{centralCluster.GetCache(), mgr.GetCache()} {
		b = b.
			WatchesRawSource(source.Kind(c, &runtimev1alpha1.MachineInstance{}, byName)).
			WatchesRawSource(source.Kind(c, &runtimev1alpha1.NetworkAttachment{}, byNetworkInstance)).
			WatchesRawSource(source.Kind(c, &runtimev1alpha1.VolumeAttachment{}, byVolumeInstance))
	}
	// A Host's labels (its migration capability and group), its drain and its
	// addresses are reflected onto every central instance whose copy is bound
	// to it.
	byHost := handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, h *runtimev1alpha1.Host) []reconcile.Request {
		copies := &runtimev1alpha1.MachineInstanceList{}
		if err := r.Pool.List(ctx, copies, index.Host.Is(h.Name)); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range copies.Items {
			reqs = append(reqs, requests(&copies.Items[i], copies.Items[i].Name)...)
		}
		return reqs
	})
	b = b.WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.Host{}, byHost))
	opts := centralOptions()
	opts.Logger = mgr.GetControllerOptions().Logger
	return b.WithOptions(startqueue.Assignments(opts, centralCluster.GetCache())).Complete(r)
}

// requests are the instances to look at for obj, which is of the instance
// name: that one and, for an execution or a grant of one, its assignment,
// whose report and whose grants depend on it. The name itself stays, as
// central may have an instance of it that waits.
func requests(obj client.Object, name string) []reconcile.Request {
	var reqs []reconcile.Request
	if name != "" {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}})
	}
	if ref := assignmentOf(obj); ref != nil {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: ref.Name}})
	}
	return reqs
}

// heldBeyondCellAgent reports whether a finalizer other than the cell agent's
// holds obj: its host's (the computelet's), or any other party's.
func heldBeyondCellAgent(obj metav1.Object) bool {
	return slices.ContainsFunc(obj.GetFinalizers(), func(f string) bool { return f != runtimev1alpha1.FinalizerCellAgent })
}
