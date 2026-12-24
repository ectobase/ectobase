// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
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
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// Reconciler delivers instances placed on CellName from central into this
// cell and keeps the copies in sync. It also reflects what each pool copy
// reports (its host, state, migration report and conditions, and the facts of
// its host) back onto the central instance's status, next to Delivered (see
// CentralStatusWith), each network grant copy's binding onto its central
// grant, and the host the cell committed the instance to onto every grant
// (status.hostBinding, see NextHostBinding). It runs in the pool cluster.
//
// In central it patches the status of its grants, besides its instances'
// status and its grants' finalizer: the bindings it reflects.
type Reconciler struct {
	// Central reads from central's pool-filtered cache and writes to central.
	Central client.Client
	// CentralReader reads central uncached. It confirms a deletion: absence
	// from the pool-filtered cache is not evidence that an object is gone,
	// since a live object whose pool label is missing or different, or a
	// broker serving the wrong pools, reads as absent there. Dropping the
	// broker's finalizer re-reads a grant through it too, when the patch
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
	// CellName is the ComputeCell this broker serves.
	CellName string
	// Refusals are the copies whose delivery the cell refused for changing a
	// bound copy's frozen fields: each is backed off, reported
	// (DeliveryHealthy) and counted, and its deletion, its grant copies and
	// its status reflection go on. Nil: none is tracked, each is retried as
	// any failure is.
	Refusals *DeliveryRefusals
	// Config reads the cell's configuration (cellconfig.Reader.Get). While
	// its restore marker is Establishing the broker neither delivers nor
	// reflects (cell allocation and fencing design §4.17): nothing moves
	// between central and the cell until every record is behind the restore
	// barrier. Nil, or a cell without a configuration, holds nothing back.
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)
}

// restoreWait is how soon an instance is looked at again while the cell's
// restore barrier is being established.
const restoreWait = 5 * time.Second

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Config != nil {
		cfg, err := r.Config(ctx)
		switch {
		case errors.Is(err, cellconfig.ErrMissing):
		case err != nil:
			return ctrl.Result{}, err
		case cfg.Restore != nil && cfg.Restore.Phase == runtimev1alpha1.CellRestoreEstablishing:
			return ctrl.Result{RequeueAfter: restoreWait}, nil
		}
	}
	wait, err := r.deliver(ctx, req)
	refused := &reflectionError{}
	if err != nil && !errors.As(err, &refused) {
		return ctrl.Result{}, err
	}
	// A binding central does not take yet holds no release back.
	if err := errors.Join(err, r.releaseCentralGrants(ctx, req.Namespace, req.Name)); err != nil {
		return ctrl.Result{}, err
	}
	r.Refusals.Reconciled(req.NamespacedName)
	return ctrl.Result{RequeueAfter: wait}, nil
}

// reflectionError are the bindings a pass could not write to central, e.g.
// of a host its ComputeCell does not list yet. Everything else of the pass
// went on; it is retried with backoff.
type reflectionError struct{ errs []error }

func (e *reflectionError) Error() string { return errors.Join(e.errs...).Error() }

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
	if replica != nil && replica.Spec.Role == runtimev1alpha1.RoleExecution {
		// The cell's own, whatever central has under its name: that one is
		// delivered once the execution is gone.
		if central != nil {
			log.FromContext(ctx).Info("not delivering an instance: the cell runs an execution under its name", "assignment", assignmentOf(replica))
		}
		return 0, nil
	}
	if central != nil && replica == nil {
		if err := r.answerWithoutCopy(ctx, central); err != nil {
			return 0, err
		}
	}
	if isAssignment(replica) || replica == nil && isAssignment(central) {
		return r.deliverAssignment(ctx, req.NamespacedName, central, replica)
	}

	var grants Grants
	deliverable := false
	if central != nil {
		if grants, err = r.centralGrants(ctx, central); err != nil {
			return 0, err
		}
		deliverable = Deliverable(central, grants, r.CellName)
	}

	switch Decide(central, replica, deliverable) {
	case Delete:
		// The cache only suggests the original is gone, or going; a live read
		// decides.
		released, err := r.originalReleased(ctx, replica, &runtimev1alpha1.MachineInstance{})
		if err != nil {
			return 0, err
		}
		if !released {
			// Placement is sticky, so a live original the cache does not show
			// has lost its pool label, or this broker serves the wrong pools.
			// Either is misconfiguration, never a reason to delete or update.
			log.FromContext(ctx).Info("keeping the copy: its central original is live but not on the served cell",
				"cell", r.CellName)
			return 0, nil
		}
		// The deletion re-enqueues the instance, so a new incarnation is
		// delivered on the next reconcile. A refused delivery of the copy
		// never holds its deletion back.
		r.Refusals.Delivered(req.NamespacedName)
		if err := r.deleteReplica(ctx, replica); err != nil {
			return 0, err
		}
		if central != nil && string(central.UID) == replica.Labels[runtimev1alpha1.LabelCentralUID] {
			// Until the copy is gone, central is told of it as before: which
			// host still has to let go, and whether that host is lost.
			if err := r.setStatus(ctx, central, replica); err != nil {
				return 0, err
			}
			return 0, r.deliverOrder(ctx, central, replica)
		}
		return 0, nil
	case Sync:
		return r.sync(ctx, central, replica, grants)
	default:
		return 0, nil
	}
}

// deliverOrder brings central's order to end the generation of a lost host
// (LabelEndHostGeneration) to copied, the copy of central that is not synced any
// more: central or the copy is being deleted, or the delegation ends. The host has to
// let go all the same, and if it is lost, central can only fence it.
func (r *Reconciler) deliverOrder(ctx context.Context, central, copied *runtimev1alpha1.MachineInstance) error {
	want := central.Labels[runtimev1alpha1.LabelEndHostGeneration]
	if copied.Labels[runtimev1alpha1.LabelEndHostGeneration] == want {
		return nil
	}
	value := any(want)
	if want == "" {
		value = nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": copied.UID, "labels": map[string]any{runtimev1alpha1.LabelEndHostGeneration: value}}})
	if err != nil {
		return err
	}
	obj := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: copied.Namespace, Name: copied.Name}}
	if err := r.Pool.Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)); ignoreGone(err) != nil {
		return fmt.Errorf("delivering the order to end a host's generation to %s: %w", copied.Name, err)
	}
	return nil
}

// answerWithoutCopy answers central's open order to end the generation of inst's
// host if that is over, for an instance without a copy in the cell: the hostwatch
// answers on the copy. The cell releases the copies of a host whose Host an
// administrator deleted, maybe before the order was there.
//
// If the generation is not over, nothing answers, and nothing has to: a copy goes
// while its Host is there only once its host let go of it, and of every grant of it
// before (computelet's release). So the statements for the backends are there, and
// the end of the epoch needs no Fence. A grant that the host got to hold only after
// that waits for the host, or for an administrator to delete the Host, which ends the
// generation.
func (r *Reconciler) answerWithoutCopy(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	ref := hosteligibility.OrderedEnd(inst, inst.Status.HostRef)
	if ref == nil {
		return nil
	}
	host, err := getOrNil(ctx, r.PoolReader, client.ObjectKey{Name: ref.Name}, &runtimev1alpha1.Host{})
	if err != nil {
		return fmt.Errorf("reading host %s to answer the order to end its generation: %w", ref.Name, err)
	}
	if !hosteligibility.Over(host, *ref) {
		return nil
	}
	// A field of its own, on this incarnation alone: an answer about a generation
	// stays true, so nothing else of the status has to be as it was read.
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": inst.UID},
		"status": map[string]any{"endedHostGeneration": ref.Generation}})
	if err != nil {
		return err
	}
	obj := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Name}}
	if err := r.Central.Status().Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)); ignoreGone(err) != nil {
		return fmt.Errorf("answering that generation %s of host %s is over: %w", ref.Generation, ref.Name, err)
	}
	return nil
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
// sync, or nil on a first delivery. A delivery of the instance that the
// cell refuses for changing a bound copy's frozen fields (B-frozen, cell
// allocation and fencing design §4.16) is recorded in Refusals and backed
// off: the copy stays as it is, and its grant copies and its status
// reflection go on. It returns how long the copy is backed off.
func (r *Reconciler) sync(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance, grants Grants) (time.Duration, error) {
	replica, err := InstanceReplica(inst)
	if err != nil {
		return 0, err
	}
	key := client.ObjectKeyFromObject(inst)
	wait, backingOff := r.Refusals.BackingOff(key, inst.Generation)
	var replicaUID types.UID
	switch {
	case backingOff && copied != nil:
		replicaUID = copied.UID
	default:
		err := r.Pool.Apply(ctx, replica, client.FieldOwner(FieldManager), client.ForceOwnership)
		if fields, frozen := FrozenFields(err); frozen && copied != nil {
			wait = r.Refusals.Refused(key, inst.Generation, fields)
			log.FromContext(ctx).Error(err, "the cell refuses the delivery: it changes a bound copy's frozen fields; backing off", "fields", fields, "retryIn", wait)
			replicaUID = copied.UID
			break
		}
		if err != nil {
			return 0, fmt.Errorf("delivering instance: %w", err)
		}
		r.Refusals.Delivered(key)
		wait = 0
		// Apply decodes the response, so the copy's pool-cluster UID is known.
		replicaUID = *replica.UID
		copied = reflectedCopy(copied, replica)
	}
	return wait, r.deliverGrants(ctx, inst, copied, grants, replicaUID)
}

// deliverGrants delivers inst's grants for its copy replicaUID, prunes the
// copies of grants it no longer names, and writes the broker's status on
// central (copied is the copy as read, or as just delivered).
func (r *Reconciler) deliverGrants(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance, grants Grants, replicaUID types.UID) error {
	keepNets, keepVols := sets.New[string](), sets.New[string]()
	var host *runtimev1alpha1.HostReference
	if copied != nil {
		host = copied.Spec.HostRef
	}
	var unreflected []error
	for _, na := range grants.Network {
		keepNets.Insert(na.Name)
		copiedNA := &runtimev1alpha1.NetworkAttachment{}
		if deliver, err := r.deliverable(ctx, na, copiedNA, replicaUID); err != nil || !deliver {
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
		// The copy as read before this delivery: its binding is the
		// computelet's, which a delivery never changes.
		bound, err := r.committedBinding(ctx, na.Status.HostBinding, inst, host)
		if err != nil {
			return err
		}
		if obj := NetworkBindingStatus(na, copiedNA, bound); obj != nil {
			if err := r.Central.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); ignoreGone(err) != nil {
				unreflected = append(unreflected, fmt.Errorf("reflecting the binding of network attachment %s: %w", na.Name, err))
			}
		}
	}
	for _, va := range grants.Volume {
		keepVols.Insert(va.Name)
		copiedVA := &runtimev1alpha1.VolumeAttachment{}
		if deliver, err := r.deliverable(ctx, va, copiedVA, replicaUID); err != nil || !deliver {
			if err != nil {
				return err
			}
			continue
		}
		obj, status, err := VolumeAttachmentReplica(va, replicaUID, host)
		if err != nil {
			return err
		}
		if err := r.applyVolumeGrant(ctx, obj, status); err != nil {
			return fmt.Errorf("delivering volume attachment %s: %w", va.Name, err)
		}
		// What an earlier host said goes before the next binding, whose
		// authorization needs it. A grant that changed enqueues the instance.
		if err := r.carryStatements(ctx, va, copiedVA); ignoreGone(err) != nil {
			unreflected = append(unreflected, err)
			continue
		} else if err != nil {
			continue
		}
		bound, err := r.volumeBinding(ctx, va, inst, host)
		if err != nil {
			return err
		}
		if obj := VolumeBindingStatus(va, bound); obj != nil {
			if err := r.Central.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); ignoreGone(err) != nil {
				unreflected = append(unreflected, fmt.Errorf("reflecting the host binding of volume attachment %s: %w", va.Name, err))
			}
		}
	}
	if err := r.pruneGrants(ctx, inst.Namespace, inst.Name, keepNets, keepVols, r.pruneUnwanted); err != nil {
		return err
	}

	if err := r.setStatus(ctx, inst, copied); err != nil {
		return err
	}
	if len(unreflected) > 0 {
		return &reflectionError{errs: unreflected}
	}
	return nil
}

// committedBinding is the binding central has to record for a grant of inst
// that shows shown (see NextHostBinding), or nil. cached is the host the
// cache shows inst's copy bound to; when it calls for another binding, a
// read of the copy past the cache decides. The caller read the grant before,
// and writes on condition that it did not change since: a broker that holds
// an old binding, from a cache behind the cell or after it lost the lease,
// never records it over a newer one.
func (r *Reconciler) committedBinding(ctx context.Context, shown *runtimev1alpha1.HostBinding, inst *runtimev1alpha1.MachineInstance, cached *runtimev1alpha1.HostReference) (*runtimev1alpha1.HostBinding, error) {
	if NextHostBinding(shown, inst, cached) == nil {
		return nil, nil
	}
	live := &runtimev1alpha1.MachineInstance{}
	if err := r.PoolReader.Get(ctx, client.ObjectKeyFromObject(inst), live); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil // its deletion re-enqueues the instance
		}
		return nil, fmt.Errorf("reading the copy of %s live: %w", inst.Name, err)
	}
	if live.Labels[runtimev1alpha1.LabelCentralUID] != string(inst.UID) {
		return nil, nil
	}
	return NextHostBinding(shown, inst, live.Spec.HostRef), nil
}

// volumeBinding is committedBinding for the volume grant va, but nil until host,
// the one the cache shows, holds va's copy: it is labelled for it, with the
// computelet's finalizer, and its instance is still bound there, held and not
// leaving, both read past the cache and in this order. Then the host sees the
// copy when it releases the instance, and lets go of it.
//
// Only a recorded binding is authorized: from there on, the backend may wait for
// the host's word that it let go, and a host that holds nothing would never say
// it (M5 contracts, 13.13.4). The host scheduler's label enqueues the instance.
func (r *Reconciler) volumeBinding(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, inst *runtimev1alpha1.MachineInstance, host *runtimev1alpha1.HostReference) (*runtimev1alpha1.HostBinding, error) {
	if NextHostBinding(va.Status.HostBinding, inst, host) == nil {
		return nil, nil
	}
	copied, bound := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.MachineInstance{}
	if err := r.PoolReader.Get(ctx, client.ObjectKeyFromObject(va), copied); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading the copy of %s live: %w", va.Name, err)
	}
	if copied.Labels[runtimev1alpha1.LabelCentralUID] != string(va.UID) || !binding.HeldFor(copied, *host) {
		return nil, nil
	}
	if err := r.PoolReader.Get(ctx, client.ObjectKeyFromObject(inst), bound); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil // its deletion re-enqueues the instance
		}
		return nil, fmt.Errorf("reading the copy of %s live: %w", inst.Name, err)
	}
	if c := metav1.GetControllerOfNoCopy(copied); bound.Labels[runtimev1alpha1.LabelCentralUID] != string(inst.UID) || c == nil || c.UID != bound.UID ||
		!binding.Holds(bound) || binding.Of(bound, true).State() != binding.Bound || *bound.Spec.HostRef != *host {
		return nil, nil
	}
	return NextHostBinding(va.Status.HostBinding, inst, host), nil
}

// deliverable reports whether the copy of the central grant original may be
// applied now, reading the copy into copied:
//   - a grant being deleted is not: releaseCentralGrants deletes its copy
//   - a copy of an earlier incarnation of the grant is replaced first (see
//     replaceStaleGrant)
//   - the broker's finalizer goes onto the central grant before its copy is
//     applied (see holdCentralGrant); a grant that is gone is not delivered
func (r *Reconciler) deliverable(ctx context.Context, original, copied client.Object, owner types.UID) (bool, error) {
	if !original.GetDeletionTimestamp().IsZero() {
		return false, nil
	}
	if stale, err := r.replaceStaleGrant(ctx, original, copied, owner); err != nil || stale {
		return false, err
	}
	held, err := r.holdCentralGrant(ctx, original)
	return held, err
}

// holdCentralGrant puts the broker's finalizer on a central grant before its
// copy is applied, by a server-side apply guarded by the grant's UID. The
// finalizer keeps the central grant, and with it the resource it grants (a
// Volume's attachment, a network's address), until its copy is gone from the
// pool cluster (see releaseCentralGrant): central never hands the resource to
// another holder while this pool may still use it. It reports false, and
// nothing is delivered, when the grant is gone.
func (r *Reconciler) holdCentralGrant(ctx context.Context, original client.Object) (bool, error) {
	if controllerutil.ContainsFinalizer(original, runtimev1alpha1.FinalizerBroker) {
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
	controllerutil.AddFinalizer(original, runtimev1alpha1.FinalizerBroker)
	return true, nil
}

// centralGrantHold is the apply that puts the broker's finalizer on a
// central grant, guarded by its UID and the resourceVersion the grant was
// read at: a grant that started being deleted since the cache read it must
// never be held again (recovery spec §8). The apiserver already refuses a
// new finalizer on an object being deleted (422, Forbidden), so the
// resourceVersion guard is defence in depth: it also refuses a hold on a
// grant changed in any other way since the read. The finalizer is the only
// field the broker applies on central grants. It is dropped by
// applyutil.DropFinalizer, never by an apply (see releaseCentralGrant).
func centralGrantHold(grant client.Object) (runtime.ApplyConfiguration, error) {
	finalizers := []string{runtimev1alpha1.FinalizerBroker}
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
		return nil, fmt.Errorf("the broker puts no finalizer on %T", grant)
	}
}

// releaseCentralGrants lets go of the central grants of the instance named
// instance that are being deleted: each one's copy is deleted, and once the
// pool cluster no longer has it, the broker's finalizer is dropped from the
// grant (see releaseCentralGrant). A volume grant's copy is held by the
// broker's own finalizer: once its host let it go, settleVolumeCopies lets
// the grant go first, with what the host said, then the copy. It runs
// on every reconcile, whatever became of the instance: its grants may
// outlive it.
func (r *Reconciler) releaseCentralGrants(ctx context.Context, namespace, instance string) error {
	if err := r.settleVolumeCopies(ctx, namespace, instance); err != nil {
		return err
	}
	if err := r.releaseLostCopies(ctx, namespace, instance); err != nil {
		return err
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.Central.List(ctx, nets, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing central network attachments: %w", err)
	}
	for i := range nets.Items {
		if na := &nets.Items[i]; na.Spec.InstanceName == instance && !na.DeletionTimestamp.IsZero() {
			if err := r.releaseCentralGrant(ctx, na, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.NetworkAttachment{}); err != nil {
				return err
			}
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.Central.List(ctx, vols, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing central volume attachments: %w", err)
	}
	for i := range vols.Items {
		if va := &vols.Items[i]; va.Spec.InstanceName == instance && !va.DeletionTimestamp.IsZero() {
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
// being deleted, gone or replaced (see originalReleased). The copy may be held
// by the computelet's finalizer until the host no longer uses it; its deletion
// re-enqueues the instance. Only once the uncached read shows no copy of
// this grant (NotFound, or a copy of another incarnation, which is never
// adopted) is the broker's finalizer dropped, which lets central release
// the grant: only that entry goes (see applyutil.DropFinalizer), so the
// foregroundDeletion or orphan finalizer of the grant's deletion stays. A
// grant this broker never delivered carries no finalizer, and nothing waits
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
	if !controllerutil.ContainsFinalizer(original, runtimev1alpha1.FinalizerBroker) {
		return nil
	}
	if err := applyutil.DropFinalizer(ctx, r.Central, r.CentralReader, original, runtimev1alpha1.FinalizerBroker); err != nil {
		return fmt.Errorf("releasing central grant %s: %w", original.GetName(), err)
	}
	return nil
}

// releaseLostCopies drops the computelet's hold on the network grant copies of the
// instance named instance that are being deleted, whose Host incarnation is gone and
// whose central original is gone too. Until then that hold keeps the copy, and the
// copy central's grant: nobody but the host can say that it let go of the interface,
// so central has to have it cut off (M5 contracts, 13.17). That the original is gone
// is no proof that it was cut off: central may have been restored from before the
// grant. It need not be one. Central never reads a copy to decide, so dropping it
// gives the interface to nobody, and what bars another holder is its provider's own
// record. Only an answer of central counts, never a failed read or the cache. The
// cache suggests that the Host is gone; the cell admits the release by a read of its
// own.
func (r *Reconciler) releaseLostCopies(ctx context.Context, namespace, instance string) error {
	copies := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.Pool.List(ctx, copies, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing network attachment copies: %w", err)
	}
	for i := range copies.Items {
		na := &copies.Items[i]
		host, uid := na.Labels[runtimev1alpha1.LabelHost], na.Annotations[runtimev1alpha1.AnnotationHostUID]
		if na.Spec.InstanceName != instance || na.DeletionTimestamp.IsZero() || assignmentOf(na) != nil || host == "" ||
			!controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerComputelet) {
			continue
		}
		h, err := getOrNil(ctx, r.Pool, client.ObjectKey{Name: host}, &runtimev1alpha1.Host{})
		if err != nil {
			return fmt.Errorf("reading host %s: %w", host, err)
		}
		if h != nil && string(h.UID) == uid {
			continue // it lets go itself
		}
		if gone, err := r.originalGone(ctx, na, &runtimev1alpha1.NetworkAttachment{}); err != nil {
			return err
		} else if !gone {
			continue
		}
		if err := applyutil.DropFinalizer(ctx, r.Pool, r.PoolReader, na, runtimev1alpha1.FinalizerComputelet); err != nil {
			return fmt.Errorf("releasing the copy %s, held for the gone host %s: %w", na.Name, host, err)
		}
		log.FromContext(ctx).Info("released a network grant copy of a gone host: central's grant is gone", "grant", na.Name, "host", host)
	}
	return nil
}

// settleVolumeCopies ends the broker's hold on the volume grant copies of
// the instance named instance that are being deleted and that nothing else
// holds any more (the computelet's finalizer is gone: its host released
// the copy, or hostwatch's forced release did, for a lost host). What its hosts
// said is first written on the copy's central original (carryStatements), if the
// copy's central UID names it and the broker holds it: only a host's own release
// puts that there (computelet.releaseVolume), so a forced release never does.
// The original may be live: its next copy is for another host, whose
// authorization needs the statement. One being deleted is then let go. Then the
// copy's own finalizer goes. A crash in between repeats the step that did not
// happen: the first are skipped once the original no longer carries the
// finalizer, and nothing is carried to it afterwards.
//
// The cache suffices: a copy being deleted gains no finalizer, so one the
// cache shows held by the broker alone is released for good, and its
// annotation, written in the same write as that release, is final.
func (r *Reconciler) settleVolumeCopies(ctx context.Context, namespace, instance string) error {
	copies := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.Pool.List(ctx, copies, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing volume attachment copies: %w", err)
	}
	for i := range copies.Items {
		va := &copies.Items[i]
		if va.Spec.InstanceName != instance || va.DeletionTimestamp.IsZero() ||
			!controllerutil.ContainsFinalizer(va, runtimev1alpha1.FinalizerBroker) || heldBeyondBroker(va) {
			continue
		}
		if isBaseGrant(va) {
			// Whoever deleted it: the cell may still hold something of it.
			if free, err := r.cellLetGo(ctx, va); err != nil {
				return err
			} else if !free {
				continue
			}
		}
		if err := r.releaseOriginalOf(ctx, va); err != nil {
			return err
		}
		if err := applyutil.DropFinalizer(ctx, r.Pool, r.PoolReader, va, runtimev1alpha1.FinalizerBroker); err != nil {
			return fmt.Errorf("releasing the copy %s: %w", va.Name, err)
		}
	}
	return nil
}

// releaseOriginalOf writes the statements of copied, a released volume grant
// copy, on its central original, if a live read shows it the copy's original (its
// central UID) and held by the broker, and then drops the broker's finalizer from
// it if it is being deleted (see settleVolumeCopies).
func (r *Reconciler) releaseOriginalOf(ctx context.Context, copied *runtimev1alpha1.VolumeAttachment) error {
	original := &runtimev1alpha1.VolumeAttachment{}
	if err := r.CentralReader.Get(ctx, client.ObjectKeyFromObject(copied), original); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("reading the central original of %s: %w", copied.Name, err)
	}
	if string(original.UID) != copied.Labels[runtimev1alpha1.LabelCentralUID] ||
		!controllerutil.ContainsFinalizer(original, runtimev1alpha1.FinalizerBroker) {
		return nil
	}
	if err := r.carryStatements(ctx, original, copied); err != nil {
		return err
	}
	if original.DeletionTimestamp.IsZero() {
		return nil
	}
	if err := applyutil.DropFinalizer(ctx, r.Central, r.CentralReader, original, runtimev1alpha1.FinalizerBroker); err != nil {
		return fmt.Errorf("releasing central grant %s: %w", original.Name, err)
	}
	log.FromContext(ctx).Info("released a central volume grant", "grant", original.Name, "statements", runtimev1alpha1.ReleaseStatements(original.Annotations))
	return nil
}

// carryStatements puts what the hosts of copied said when they let go of it
// (AnnotationReleaseStatement) on original, its central original, unread, and
// removes from there what is about a binding before the one its provider
// authorized. original must be as it was read: a change since is a conflict. It
// is as it is stored afterwards.
func (r *Reconciler) carryStatements(ctx context.Context, original, copied *runtimev1alpha1.VolumeAttachment) error {
	var authorized int64
	if a := original.Status.Authorization; a != nil {
		authorized = a.BindingRevision
	}
	change := map[string]any{}
	for _, rev := range runtimev1alpha1.ReleaseStatements(copied.Annotations) {
		if key := runtimev1alpha1.ReleaseStatementKey(rev); rev >= authorized && original.Annotations[key] == "" {
			change[key] = copied.Annotations[key]
		}
	}
	for _, rev := range runtimev1alpha1.ReleaseStatements(original.Annotations) {
		if rev < authorized {
			change[runtimev1alpha1.ReleaseStatementKey(rev)] = nil
		}
	}
	if len(change) == 0 {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": original.UID, "resourceVersion": original.ResourceVersion, "annotations": change}})
	if err != nil {
		return err
	}
	if err := r.Central.Patch(ctx, original, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)); err != nil {
		return fmt.Errorf("carrying the release statements of %s to central: %w", copied.Name, err)
	}
	return nil
}

// replaceStaleGrant reads the pool copy of the central grant original into
// copied, and reports whether it is the copy of an earlier incarnation: its
// central-uid label is not the original's UID, or it is controlled by
// another instance copy than owner (an earlier incarnation of the instance
// copy). Such a copy is never adopted, nor re-owned: a copy keeps its
// controller while it may carry a host label, which the binding controller
// set for that controller's binding (the binding invariant, plan B,
// Deviations, Phase 4); applying onto it would also relabel a copy the
// computelet may still hold by its finalizer, attached under the old id. It is
// deleted instead (guarded by its UID), and nothing is applied while it
// exists. Its deletion, once its finalizers are gone, re-enqueues the
// instance, and the next sync delivers the new incarnation. The current
// incarnation's copy being deleted is not applied onto either, and reports
// true as well. So does the grant of an execution that has the name: it is the
// cell's own, and left alone.
func (r *Reconciler) replaceStaleGrant(ctx context.Context, original, copied client.Object, owner types.UID) (bool, error) {
	if err := r.Pool.Get(ctx, client.ObjectKeyFromObject(original), copied); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("reading the copy of %s: %w", original.GetName(), err)
	}
	if assignmentOf(copied) != nil {
		return true, nil
	}
	if copied.GetLabels()[runtimev1alpha1.LabelCentralUID] == string(original.GetUID()) {
		if c := metav1.GetControllerOfNoCopy(copied); c == nil || c.UID == owner {
			// A copy being deleted takes no apply (its finalizers stay as
			// they are); its release re-enqueues the instance.
			return !copied.GetDeletionTimestamp().IsZero(), nil
		}
	}
	if copied.GetDeletionTimestamp().IsZero() {
		if err := r.deleteGrantCopy(ctx, copied); err != nil {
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
// read its central original into. The grants of an execution are not copies,
// and never handed to it.
func (r *Reconciler) pruneGrants(ctx context.Context, namespace, instance string, keepNets, keepVols sets.Set[string],
	prune func(ctx context.Context, copied, original client.Object) error) error {
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.Pool.List(ctx, nets, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing network attachment copies: %w", err)
	}
	for i := range nets.Items {
		na := &nets.Items[i]
		if na.Spec.InstanceName == instance && !keepNets.Has(na.Name) && assignmentOf(na) == nil {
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
		if va.Spec.InstanceName == instance && !keepVols.Has(va.Name) && assignmentOf(va) == nil {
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
// is being deleted, which waits for it: a grant's is held by the broker's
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

// deleteReplica removes an instance's copy, whose central original a live
// read has shown gone, replaced or being deleted, and its grants' copies. The grant copies
// are owned by the instance's copy, so they go with it whatever their central
// originals look like. A cell runs no garbage collector: the owner
// references remove nothing, and these deletions are the only ones. (A cell
// adds no foregroundDeletion or orphan finalizer either, so no deletion
// waits for a collector; see cellserver.noGarbageCollector.) A grant copy
// whose instance copy is gone, or was re-created under another UID, is no
// longer visible to the host that holds it. If that host still holds it and is
// gone, a volume's is released by the hostwatch and a network's by the broker
// (releaseLostCopies).
func (r *Reconciler) deleteReplica(ctx context.Context, replica *runtimev1alpha1.MachineInstance) error {
	deleteCopy := func(ctx context.Context, copied, _ client.Object) error {
		return r.deleteGrantCopy(ctx, copied)
	}
	if err := r.pruneGrants(ctx, replica.Namespace, replica.Name, sets.New[string](), sets.New[string](), deleteCopy); err != nil {
		return err
	}
	return deleteExact(ctx, r.Pool, replica)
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
	runs := copied
	if isAssignment(inst) && copied != nil {
		var err error
		if runs, err = r.execution(ctx, copied); err != nil {
			return err
		}
	}
	facts, err := r.hostFacts(ctx, inst, runs)
	if err != nil {
		return err
	}
	var obj *runtimeac.MachineInstanceApplyConfiguration
	if isAssignment(inst) {
		obj = AssignmentStatus(inst, copied, runs, facts, metav1.Now())
	} else {
		obj = CentralStatusWith(inst, copied, facts, metav1.Now())
	}
	if obj == nil {
		return nil
	}
	return r.Central.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership)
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
func (r *Reconciler) hostFacts(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance) (*HostFacts, error) {
	if copied == nil || copied.Spec.HostRef == nil {
		return nil, nil
	}
	h := &runtimev1alpha1.Host{}
	if err := r.Pool.Get(ctx, client.ObjectKey{Name: copied.Spec.HostRef.Name}, h); err != nil {
		if apierrors.IsNotFound(err) {
			return &HostFacts{
				Capabilities: inst.Status.HostCapabilities, MigrationGroup: inst.Status.HostMigrationGroup,
				Addresses: inst.Status.HostAddresses, Ref: inst.Status.HostRef,
			}, nil
		}
		return nil, fmt.Errorf("reading host %s: %w", copied.Spec.HostRef.Name, err)
	}
	facts := FactsOf(h)
	facts.Ref = copied.Spec.HostRef
	return facts, nil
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
	if r.PoolReader == nil {
		r.PoolReader = mgr.GetAPIReader()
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

	b := ctrl.NewControllerManagedBy(mgr).Named("broker")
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
		if err := r.Pool.List(ctx, copies, client.MatchingLabels{runtimev1alpha1.LabelHost: h.Name}); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range copies.Items {
			reqs = append(reqs, requests(&copies.Items[i], copies.Items[i].Name)...)
		}
		// Without a copy the broker answers for the Host itself (answerWithoutCopy).
		ordered := &runtimev1alpha1.MachineInstanceList{}
		if err := r.Central.List(ctx, ordered, client.HasLabels{runtimev1alpha1.LabelEndHostGeneration}); err != nil {
			return reqs
		}
		for i := range ordered.Items {
			if ref := hosteligibility.OrderedEnd(&ordered.Items[i], ordered.Items[i].Status.HostRef); ref != nil && ref.Name == h.Name {
				reqs = append(reqs, requests(&ordered.Items[i], ordered.Items[i].Name)...)
			}
		}
		return reqs
	})
	b = b.WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.Host{}, byHost))
	return b.Complete(r)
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

// heldBeyondBroker reports whether a finalizer other than the broker's
// holds obj: its host's (the computelet's), or any other party's.
func heldBeyondBroker(obj metav1.Object) bool {
	return slices.ContainsFunc(obj.GetFinalizers(), func(f string) bool { return f != runtimev1alpha1.FinalizerBroker })
}
