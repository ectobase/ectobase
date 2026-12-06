// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// FieldManager is the server-side-apply field manager of the instance controller.
const FieldManager = "ectobase-instance-controller"

// foreignRetry is how long to wait before re-checking an object that still
// belongs to another Machine incarnation.
const foreignRetry = 5 * time.Second

// epochRetry is how soon a Machine is reconciled again after a Volume changed
// while its next attachment epoch was taken.
const epochRetry = time.Second

// EpochFieldManager is the field manager under which the instance controller
// initialises Machine.status.epoch to 1. The lifecycle controller owns the
// epoch from then on (recovery spec §2). A manager of its own keeps the
// instance controller's other status applies, which leave the epoch out,
// from removing it: an apply removes what its manager owned and left out.
const EpochFieldManager = "ectobase-instance-controller-epoch"

// Reconciler expands a Machine into its MachineInstance and grants for the
// current epoch. It writes only the fields it owns, so fields written by
// other controllers (e.g. the scheduler's poolRef) are never touched.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache: the SingleWriter check and the Volume's
	// epoch counter must see the apiserver's current state. SetupWithManager
	// defaults it to the manager's.
	APIReader client.Reader
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &computev1alpha1.Machine{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !m.DeletionTimestamp.IsZero() {
		// Owner-reference garbage collection removes the realization.
		return ctrl.Result{}, nil
	}

	epoch := m.Status.Epoch
	if epoch == 0 {
		epoch = 1
	}

	instName := InstanceName(m, epoch)
	existing := &runtimev1alpha1.MachineInstance{}
	found, err := r.lookup(ctx, existing, client.ObjectKey{Namespace: m.Namespace, Name: instName})
	if err != nil {
		return ctrl.Result{}, err
	}
	if found && !ownedBy(existing, m.UID) {
		ctrl.LoggerFrom(ctx).Info("instance belongs to an earlier incarnation of this Machine; waiting for its removal", "instance", instName)
		return ctrl.Result{RequeueAfter: foreignRetry}, nil
	}

	// The instance controller writes the epoch only to initialise it, and
	// only once no instance of an earlier incarnation holds the name.
	if m.Status.Epoch == 0 {
		if err := r.initEpoch(ctx, m); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				// A stale read of the Machine, or a Machine gone: look again.
				return ctrl.Result{RequeueAfter: epochRetry}, nil
			}
			return ctrl.Result{}, fmt.Errorf("initialising the machine's epoch: %w", err)
		}
	}

	// Once the lifecycle controller fenced this epoch, nothing new is granted
	// at it: a grant created after the Fence was derived (one that waited on
	// its Volume, say) would not be cut off by it. The epoch's next is. Its
	// status is frozen, but for an earlier epoch's state and host, which an
	// epoch fenced right after the advance would otherwise keep showing.
	if fenced, err := r.fenced(ctx, m, epoch); err != nil {
		return ctrl.Result{}, err
	} else if fenced {
		if err := r.pruneOlderEpochs(ctx, m, epoch); err != nil {
			return ctrl.Result{}, err
		}
		var current *runtimev1alpha1.MachineInstance
		if found {
			current = existing
		}
		return r.applyStatus(ctx, ProjectFenced(m, current))
	}

	class, err := r.resolveClass(ctx, m, epoch, existing, found)
	if err != nil {
		return ctrl.Result{}, err
	}

	previous, err := r.previousPool(ctx, m, epoch, existing, found)
	if err != nil {
		return ctrl.Result{}, err
	}
	inst := ExpandInstance(m, epoch, class, previous)
	if err := r.Apply(ctx, inst, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ctrl.Result{}, fmt.Errorf("applying machine instance: %w", err)
	}

	// A network grant of an earlier incarnation stops the pass before any
	// volume epoch is taken: an epoch taken for a pass that applies no
	// attachment would be a gap, one per retry.
	for _, iface := range m.Spec.Interfaces {
		name := GrantName(m, epoch, iface.Name)
		if foreign, err := r.belongsToOther(ctx, &runtimev1alpha1.NetworkAttachment{}, client.ObjectKey{Namespace: m.Namespace, Name: name}, m.UID); err != nil {
			return ctrl.Result{}, err
		} else if foreign {
			ctrl.LoggerFrom(ctx).Info("grant belongs to an earlier incarnation of this Machine; waiting for its removal", "grant", name)
			return ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
	}

	volumes, err := r.volumeGrants(ctx, m, epoch)
	if errors.Is(err, errEpochRace) {
		return ctrl.Result{RequeueAfter: epochRetry}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	// Apply decodes the server response into inst, so its UID is now known.
	nets, vols := ExpandGrants(m, epoch, *inst.UID, volumes.grants)
	keepNets, keepVols := sets.New[string](), sets.New[string]()
	for _, na := range nets {
		if err := r.Apply(ctx, na, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return ctrl.Result{}, fmt.Errorf("applying network attachment %s: %w", *na.Name, err)
		}
		keepNets.Insert(*na.Name)
	}
	for _, va := range vols {
		if foreign, err := r.belongsToOther(ctx, &runtimev1alpha1.VolumeAttachment{}, client.ObjectKey{Namespace: m.Namespace, Name: *va.Name}, m.UID); err != nil {
			return ctrl.Result{}, err
		} else if foreign {
			ctrl.LoggerFrom(ctx).Info("grant belongs to an earlier incarnation of this Machine; waiting for its removal", "grant", *va.Name)
			return ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
		if err := r.Apply(ctx, va, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			if va.UID != nil && (apierrors.IsConflict(err) || apierrors.IsNotFound(err)) {
				// The attachment the cache showed is gone; the cache catching
				// up gives its volume a new one, under the next epoch.
				return ctrl.Result{RequeueAfter: epochRetry}, nil
			}
			return ctrl.Result{}, fmt.Errorf("applying volume attachment %s: %w", *va.Name, err)
		}
		keepVols.Insert(*va.Name)
	}

	if err := r.prune(ctx, m, epoch, keepNets, keepVols); err != nil {
		return ctrl.Result{}, err
	}
	// The current epoch is applied: what the lifecycle controller advanced
	// the Machine past goes.
	if err := r.pruneOlderEpochs(ctx, m, epoch); err != nil {
		return ctrl.Result{}, err
	}

	// Machine.status projects the current-epoch instance. The instance was
	// read before the apply above; its status changes re-enqueue the Machine
	// through the instance watch.
	var current *runtimev1alpha1.MachineInstance
	if found {
		current = existing
	}
	if res, err := r.applyStatus(ctx, ProjectStatus(m, current, VolumesReady(volumes.issues), metav1.Now())); err != nil || res.RequeueAfter > 0 {
		return res, err
	}

	if volumes.foreign {
		return ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	return ctrl.Result{}, nil
}

// applyStatus applies the Machine status the instance controller projected,
// if any. A stale read of the Machine is retried quietly once the cache
// catches up.
func (r *Reconciler) applyStatus(ctx context.Context, status *computeac.MachineApplyConfiguration) (ctrl.Result, error) {
	if status == nil {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Apply(ctx, status, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, fmt.Errorf("applying machine status: %w", err)
	}
	return ctrl.Result{}, nil
}

// lookup gets the object named key into obj from the cache and reports
// whether it exists.
func (r *Reconciler) lookup(ctx context.Context, obj client.Object, key client.ObjectKey) (bool, error) {
	return lookupIn(ctx, r.Client, obj, key)
}

// lookupIn gets the object named key into obj from reader and reports
// whether it exists.
func lookupIn(ctx context.Context, reader client.Reader, obj client.Object, key client.ObjectKey) (bool, error) {
	if err := reader.Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// ownedBy reports whether obj belongs to the Machine with the given UID.
func ownedBy(obj client.Object, uid types.UID) bool {
	return obj.GetLabels()[runtimev1alpha1.LabelMachineUID] == string(uid)
}

// belongsToOther reports whether an object named key exists and belongs to
// a different Machine UID — an earlier incarnation of this Machine that
// garbage collection has not removed yet. Such objects must not be
// force-applied, which would silently adopt them.
func (r *Reconciler) belongsToOther(ctx context.Context, obj client.Object, key client.ObjectKey, uid types.UID) (bool, error) {
	found, err := r.lookup(ctx, obj, key)
	return found && !ownedBy(obj, uid), err
}

// resolveClass returns the class the instance is realized with, its recovery
// policy included. It is fixed per Machine incarnation: the instance of the
// first epoch reads it from the MachineClass, every later epoch inherits it
// from the instance of the epoch before, as the apiserver shows it, and an
// existing instance keeps its own. Edits to the class, or its deletion,
// therefore never change or block a recovery. Only when the instance of the
// epoch before is gone too is the MachineClass read again.
func (r *Reconciler) resolveClass(ctx context.Context, m *computev1alpha1.Machine, epoch int64, inst *runtimev1alpha1.MachineInstance, found bool) (runtimev1alpha1.InstanceClass, error) {
	if found && inst.Spec.Class.Name != "" {
		return inst.Spec.Class, nil
	}
	if epoch > 1 {
		prev := &runtimev1alpha1.MachineInstance{}
		ok, err := lookupIn(ctx, r.APIReader, prev, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, epoch-1)})
		if err != nil {
			return runtimev1alpha1.InstanceClass{}, fmt.Errorf("reading the instance of epoch %d: %w", epoch-1, err)
		}
		if ok && ownedBy(prev, m.UID) && prev.Spec.Class.Name != "" {
			return *prev.Spec.Class.DeepCopy(), nil
		}
	}
	class := &computev1alpha1.MachineClass{}
	if err := r.Get(ctx, client.ObjectKey{Name: m.Spec.MachineClassRef.Name}, class); err != nil {
		return runtimev1alpha1.InstanceClass{}, fmt.Errorf("getting machine class %q: %w", m.Spec.MachineClassRef.Name, err)
	}
	resolved := runtimev1alpha1.InstanceClass{Name: class.Name, Resources: class.Spec.Resources.DeepCopy()}
	if rec := class.Spec.Recovery; rec != nil && rec.Policy != "" {
		resolved.Recovery = &runtimev1alpha1.InstanceRecovery{Policy: runtimev1alpha1.RecoveryPolicy(rec.Policy)}
	}
	return resolved, nil
}

// prune deletes this epoch's grants that are no longer desired. Earlier
// epochs go whole (see pruneOlderEpochs).
func (r *Reconciler) prune(ctx context.Context, m *computev1alpha1.Machine, epoch int64, keepNets, keepVols sets.Set[string]) error {
	selector := client.MatchingLabels{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}

	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(m.Namespace), selector); err != nil {
		return fmt.Errorf("listing network attachments: %w", err)
	}
	for i := range nets.Items {
		if na := &nets.Items[i]; !keepNets.Has(na.Name) {
			err := r.Delete(ctx, na, client.Preconditions{UID: &na.UID})
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return fmt.Errorf("pruning network attachment %s: %w", na.Name, err)
			}
		}
	}

	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(m.Namespace), selector); err != nil {
		return fmt.Errorf("listing volume attachments: %w", err)
	}
	for i := range vols.Items {
		if va := &vols.Items[i]; !keepVols.Has(va.Name) {
			err := r.Delete(ctx, va, client.Preconditions{UID: &va.UID})
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return fmt.Errorf("pruning volume attachment %s: %w", va.Name, err)
			}
		}
	}

	return nil
}

// SetupWithManager registers the controller. Runtime objects map back to
// their Machine through the runtime.ectobase.dev/machine label, so deleted
// or drifted objects are re-converged. A Volume, and every VolumeAttachment
// of it, also maps to every Machine in its namespace that names the Volume:
//   - a placement re-labels their attachments
//   - a Volume created late clears VolumeNotFound
//   - the holder's attachment being deleted lets a waiting Machine attach
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}

	machineOf := func(obj client.Object) []reconcile.Request {
		name, ok := obj.GetLabels()[runtimev1alpha1.LabelMachine]
		if !ok {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
	}
	toMachine := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		return machineOf(obj)
	})

	volumeUsers := func(ctx context.Context, namespace, volume string) []reconcile.Request {
		machines := &computev1alpha1.MachineList{}
		if err := r.List(ctx, machines, client.InNamespace(namespace)); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range machines.Items {
			for _, v := range machines.Items[i].Spec.Volumes {
				if v.VolumeRef != nil && v.VolumeRef.Name == volume {
					reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&machines.Items[i])})
					break
				}
			}
		}
		return reqs
	}
	volumeToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		return volumeUsers(ctx, obj.GetNamespace(), obj.GetName())
	})
	volumeGrantToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		reqs := machineOf(obj)
		if va, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok {
			reqs = append(reqs, volumeUsers(ctx, va.Namespace, va.Spec.VolumeRef.Name)...)
		}
		return reqs
	})

	classToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		machines := &computev1alpha1.MachineList{}
		if err := r.List(ctx, machines); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range machines.Items {
			if machines.Items[i].Spec.MachineClassRef.Name == obj.GetName() {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&machines.Items[i])})
			}
		}
		return reqs
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("instance").
		For(&computev1alpha1.Machine{}).
		Watches(&runtimev1alpha1.MachineInstance{}, toMachine).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toMachine).
		Watches(&runtimev1alpha1.VolumeAttachment{}, volumeGrantToMachines).
		Watches(&storagev1alpha1.Volume{}, volumeToMachines).
		Watches(&computev1alpha1.MachineClass{}, classToMachines).
		Complete(r)
}

// initEpoch sets m's status.epoch to 1 under EpochFieldManager, guarded by
// m's UID and the resourceVersion it was read at, and records on m what it
// wrote: the pass goes on at epoch 1, and its own status apply is guarded by
// the resourceVersion this one answered with.
func (r *Reconciler) initEpoch(ctx context.Context, m *computev1alpha1.Machine) error {
	obj := computeac.Machine(m.Name, m.Namespace).
		WithUID(m.UID).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(computeac.MachineStatus().WithEpoch(1))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(EpochFieldManager), client.ForceOwnership); err != nil {
		return err
	}
	m.Status.Epoch = 1
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	return nil
}

// fenced reports whether the Fence of m's epoch exists, as the apiserver
// shows it: the Fence named after the epoch's instance, of this Machine (its
// machineRef UID) and this epoch. A Fence left by an earlier incarnation of
// the Machine does not count. The read goes past the cache, which may not
// show a Fence created moments ago.
func (r *Reconciler) fenced(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (bool, error) {
	f := &runtimev1alpha1.Fence{}
	ok, err := lookupIn(ctx, r.APIReader, f, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, epoch)})
	if err != nil {
		return false, fmt.Errorf("reading the fence of epoch %d: %w", epoch, err)
	}
	return ok && f.Spec.MachineRef.UID == m.UID && f.Spec.Epoch == epoch, nil
}

// previousPool returns the pool to record as the instance's previousPoolRef.
// It is decided once, when the instance of epoch is first expanded: the pool
// the instance of the epoch before was placed on, if it is this Machine's and
// placed. An existing instance keeps what it records.
func (r *Reconciler) previousPool(ctx context.Context, m *computev1alpha1.Machine, epoch int64, existing *runtimev1alpha1.MachineInstance, found bool) (string, error) {
	if found {
		if ref := existing.Spec.PreviousPoolRef; ref != nil {
			return ref.Name, nil
		}
		return "", nil
	}
	if epoch <= 1 {
		return "", nil
	}
	prev := &runtimev1alpha1.MachineInstance{}
	ok, err := r.lookup(ctx, prev, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, epoch-1)})
	if err != nil || !ok || !ownedBy(prev, m.UID) || prev.Spec.PoolRef == nil {
		return "", err
	}
	return prev.Spec.PoolRef.Name, nil
}

// pruneOlderEpochs deletes m's instances and grants of epochs below epoch,
// each guarded by its UID. The lifecycle controller advanced the Machine
// past them once their Fence was Complete; their grants stay held by their
// finalizers until each holder let go.
func (r *Reconciler) pruneOlderEpochs(ctx context.Context, m *computev1alpha1.Machine, epoch int64) error {
	if epoch <= 1 {
		return nil
	}
	ofMachine := client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}
	var objs []client.Object
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return fmt.Errorf("listing network attachments: %w", err)
	}
	for i := range nets.Items {
		objs = append(objs, &nets.Items[i])
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return fmt.Errorf("listing volume attachments: %w", err)
	}
	for i := range vols.Items {
		objs = append(objs, &vols.Items[i])
	}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return fmt.Errorf("listing instances: %w", err)
	}
	for i := range instances.Items {
		objs = append(objs, &instances.Items[i])
	}
	for _, obj := range objs {
		if !olderEpoch(obj, epoch) || !obj.GetDeletionTimestamp().IsZero() {
			continue
		}
		uid := obj.GetUID()
		if err := r.Delete(ctx, obj, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return fmt.Errorf("pruning %s of an earlier epoch: %w", obj.GetName(), err)
		}
	}
	return nil
}

// olderEpoch reports whether obj's epoch label names an epoch below epoch.
func olderEpoch(obj client.Object, epoch int64) bool {
	e, err := strconv.ParseInt(obj.GetLabels()[runtimev1alpha1.LabelEpoch], 10, 64)
	return err == nil && e < epoch
}
