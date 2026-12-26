// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/liveness"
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
// other controllers (e.g. the scheduler's cellRef) are never touched.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache: a Volume's holder and its epoch counter
	// must be the apiserver's current ones. SetupWithManager
	// defaults it to the manager's.
	APIReader client.Reader
	// LeaseNamespace holds the provider Leases, by which a provider runs.
	// Default runtimev1alpha1.DefaultProviderLeaseNamespace.
	LeaseNamespace string

	leases liveness.Observer
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if err := r.letInstancesGo(ctx, req.NamespacedName); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.releaseVolumes(ctx, req.NamespacedName); err != nil {
		return ctrl.Result{}, err
	}
	m := &computev1alpha1.Machine{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !m.DeletionTimestamp.IsZero() {
		// The lifecycle controller ends its delegation, for as long as that takes.
		return ctrl.Result{}, r.dropPlaces(ctx, m)
	}

	if m.Status.Epoch == 0 {
		// It takes its first epoch only once no assignment of an earlier incarnation holds
		// the name.
		first := &runtimev1alpha1.MachineInstance{}
		name := InstanceName(m, NextEpoch(m))
		if found, err := r.lookup(ctx, first, client.ObjectKey{Namespace: m.Namespace, Name: name}); err != nil {
			return ctrl.Result{}, err
		} else if found && !ownedBy(first, m.UID) {
			ctrl.LoggerFrom(ctx).Info("assignment belongs to an earlier incarnation of this Machine; waiting for its removal", "instance", name)
			return ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
		if res, started, err := r.start(ctx, m); err != nil || !started {
			return res, err
		}
	}
	return r.delegated(ctx, m)
}

// classNotFound returns err as a *ClassNotFoundError, logged, or nil when it
// is none.
func classNotFound(ctx context.Context, err error) *ClassNotFoundError {
	var noClass *ClassNotFoundError
	if !errors.As(err, &noClass) {
		return nil
	}
	ctrl.LoggerFrom(ctx).Info("waiting for a NetworkAttachmentClass or its NetworkPlugin", "reason", noClass.Error())
	return noClass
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

// GaveBack reports whether a's cell gave the Machine back, as no host there takes it: the
// cell does not start it any more, and nothing of it runs there. again: every cell in which
// central sees room has done so since the last time that this was so, a's for the second
// time, as central found no other for it. A new round of all of them begins then.
func GaveBack(a *runtimev1alpha1.MachineInstance) (given, again bool) {
	given = a != nil && a.Spec.CellRef != nil && a.Status.Execution != nil && a.Status.Execution.GivenBack()
	return given, given && slices.Contains(a.Spec.AvoidCells, a.Spec.CellRef.Name)
}

// carried are the options of m's assignment at its epoch: what its first expansion
// decided (the cell to prefer, those to take last, the migration group of a live target)
// is kept; at its first expansion the cell is the epoch below's. Its power is Off while
// an offline migration stops it, and while a stop is not over (see StaysOff). existing is
// that assignment, if there is one (found).
func (r *Reconciler) carried(ctx context.Context, m *computev1alpha1.Machine, existing *runtimev1alpha1.MachineInstance, found bool) (InstanceOptions, error) {
	opts := InstanceOptions{Role: runtimev1alpha1.RoleAssignment, PowerOff: StopsToMove(m)}
	if found {
		opts.PowerOff = opts.PowerOff || StaysOff(existing)
		opts.PreviousCell, opts.AvoidCells = existing.Spec.PreviousCellRef, existing.Spec.AvoidCells
		opts.MigrationGroup = existing.Spec.MigrationGroup
		if mig := existing.Spec.Migration; mig != nil {
			opts.ReceiveAttemptID = mig.ReceiveAttemptID
		}
		return opts, nil
	}
	// Past the cache: the last word of the cell before counts.
	prev, err := instanceBelow(ctx, r.APIReader, m, m.Status.Epoch)
	if err != nil || prev == nil {
		return opts, err
	}
	opts.PreviousCell = prev.Spec.CellRef
	if given, again := GaveBack(prev); given {
		// It had no room: it comes last, after those that had none before it.
		if !again {
			opts.AvoidCells = slices.Clone(prev.Spec.AvoidCells)
		}
		opts.AvoidCells = append(opts.AvoidCells, prev.Spec.CellRef.Name)
	}
	return opts, nil
}

// instanceBelow returns m's instance of the highest epoch below epoch, as
// reader shows it, or nil: the instance of epoch-1 when it is m's, else the
// highest one listed. Epochs a migration attempt burned leave gaps. An
// instance being deleted is taken only when no other is left: a rolled-back
// target, still terminating while its pool releases it, is no epoch the
// Machine ran at, and its pool is not the one to prefer.
func instanceBelow(ctx context.Context, reader client.Reader, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.MachineInstance, error) {
	if epoch <= 1 {
		return nil, nil
	}
	prev := &runtimev1alpha1.MachineInstance{}
	ok, err := lookupIn(ctx, reader, prev, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, epoch-1)})
	if err != nil {
		return nil, fmt.Errorf("reading the instance of epoch %d: %w", epoch-1, err)
	}
	if ok && ownedBy(prev, m.UID) && prev.DeletionTimestamp.IsZero() {
		return prev, nil
	}
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := reader.List(ctx, list, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return nil, fmt.Errorf("listing the instances below epoch %d: %w", epoch, err)
	}
	var best, terminating *runtimev1alpha1.MachineInstance
	for i := range list.Items {
		it := &list.Items[i]
		if !ownedBy(it, m.UID) || it.Spec.Epoch >= epoch {
			continue
		}
		if !it.DeletionTimestamp.IsZero() {
			if terminating == nil || terminating.Spec.Epoch < it.Spec.Epoch {
				terminating = it
			}
			continue
		}
		if best == nil || best.Spec.Epoch < it.Spec.Epoch {
			best = it
		}
	}
	if best == nil {
		return terminating, nil
	}
	return best, nil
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

// resolveClass returns the class the instance is realized with, its
// migration modes included. It is fixed per Machine incarnation:
// the instance of the first epoch reads it from the MachineClass, every later
// epoch inherits it from the instance of the highest epoch below (see
// instanceBelow), as the apiserver shows it, and an
// existing instance keeps its own. Edits to the class, or its deletion,
// therefore never change or block a recovery. Only when the instance of the
// epoch before is gone too is the MachineClass read again.
func (r *Reconciler) resolveClass(ctx context.Context, m *computev1alpha1.Machine, epoch int64, inst *runtimev1alpha1.MachineInstance, found bool) (runtimev1alpha1.InstanceClass, error) {
	if found && inst.Spec.Class.Name != "" {
		return inst.Spec.Class, nil
	}
	prev, err := instanceBelow(ctx, r.APIReader, m, epoch)
	if err != nil {
		return runtimev1alpha1.InstanceClass{}, err
	}
	if prev != nil && prev.Spec.Class.Name != "" {
		return *prev.Spec.Class.DeepCopy(), nil
	}
	class := &computev1alpha1.MachineClass{}
	if err := r.Get(ctx, client.ObjectKey{Name: m.Spec.MachineClassRef.Name}, class); err != nil {
		return runtimev1alpha1.InstanceClass{}, fmt.Errorf("getting machine class %q: %w", m.Spec.MachineClassRef.Name, err)
	}
	resolved := runtimev1alpha1.InstanceClass{Name: class.Name, Resources: class.Spec.Resources.DeepCopy()}
	if mig := class.Spec.Migration; mig != nil {
		modes := make([]runtimev1alpha1.MigrationMode, 0, len(mig.Modes))
		for _, mode := range mig.Modes {
			modes = append(modes, runtimev1alpha1.MigrationMode(mode))
		}
		resolved.Migration = &runtimev1alpha1.InstanceClassMigration{Modes: modes}
	}
	return resolved, nil
}

// SetupWithManager registers the controller. Runtime objects map back to
// their Machine through the runtime.ectobase.dev/machine label, so deleted
// or drifted objects are re-converged. A Volume also maps to every Machine in its
// namespace that names it:
//   - a placement re-labels their attachments
//   - a Volume created late clears VolumeNotFound
//   - one without a holder any more lets a waiting Machine attach
//
// It maps to its holder too, by name, also if that Machine is gone, and so does an
// attachment of it: the holder is cleared once the last one has gone (releaseVolumes). A
// Machine that goes, or whose volumes change, maps to every other one that names a volume
// of it, as that one says whether the holder releases it.
//
// A MachineClass maps to every Machine of it, and a NetworkAttachmentClass to
// every Machine with an interface of it (a class created late clears
// NetworkReady=False/ClassNotFound). A NetworkPlugin registered maps to every
// Machine with an interface of a class it serves (NetworkReady=False/NoProvider). A
// VolumePool registered maps to every Machine with a grant that waits for it
// (HostScheduled=False).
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
				if v.VolumeRef.Name == volume {
					reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&machines.Items[i])})
					break
				}
			}
		}
		return reqs
	}
	holderOf := func(vol *storagev1alpha1.Volume) []reconcile.Request {
		if vol.Status.Holder == nil {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: vol.Namespace, Name: vol.Status.Holder.Name}}}
	}
	volumeToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		reqs := volumeUsers(ctx, obj.GetNamespace(), obj.GetName())
		if vol, ok := obj.(*storagev1alpha1.Volume); ok {
			reqs = append(reqs, holderOf(vol)...)
		}
		return reqs
	})
	volumeGrantToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		reqs := machineOf(obj)
		if va, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok {
			vol := &storagev1alpha1.Volume{}
			if found, err := r.lookup(ctx, vol, client.ObjectKey{Namespace: va.Namespace, Name: va.Spec.VolumeRef.Name}); err == nil && found {
				reqs = append(reqs, holderOf(vol)...)
			}
		}
		return reqs
	})
	leaves := builder.WithPredicates(predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			was, ok1 := e.ObjectOld.(*computev1alpha1.Machine)
			now, ok2 := e.ObjectNew.(*computev1alpha1.Machine)
			return ok1 && ok2 && (was.DeletionTimestamp.IsZero() != now.DeletionTimestamp.IsZero() || !slices.Equal(was.Spec.Volumes, now.Spec.Volumes))
		},
	})
	toWaiting := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		m, ok := obj.(*computev1alpha1.Machine)
		if !ok {
			return nil
		}
		var reqs []reconcile.Request
		for _, v := range m.Spec.Volumes {
			reqs = append(reqs, volumeUsers(ctx, m.Namespace, v.VolumeRef.Name)...)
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
	// A NetworkAttachmentClass created (or re-created) lets a Machine whose
	// interface waits for it expand: every Machine with an interface of the
	// class is enqueued.
	classUsers := func(ctx context.Context, classes sets.Set[string]) []reconcile.Request {
		machines := &computev1alpha1.MachineList{}
		if err := r.List(ctx, machines); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range machines.Items {
			if slices.ContainsFunc(machines.Items[i].Spec.Interfaces, func(iface computev1alpha1.MachineInterface) bool {
				return classes.Has(iface.Attachment.ClassName)
			}) {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&machines.Items[i])})
			}
		}
		return reqs
	}
	networkClassToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		return classUsers(ctx, sets.New(obj.GetName()))
	})
	networkPluginToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		list := &networkingv1alpha1.NetworkAttachmentClassList{}
		if err := r.List(ctx, list); err != nil {
			return nil
		}
		classes := sets.New[string]()
		for i := range list.Items {
			if list.Items[i].Spec.Plugin == obj.GetName() {
				classes.Insert(list.Items[i].Name)
			}
		}
		return classUsers(ctx, classes)
	})
	// A VolumePool registered maps to the Machines whose grants wait for it
	// to name their storage provider (see storageProviders): without one they
	// fit no host. A grant the cache does not show yet enqueues its Machine
	// itself.
	volumePoolToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		vas := &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.List(ctx, vas, client.MatchingLabels{storagev1alpha1.LabelVolumePool: obj.GetName()}); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range vas.Items {
			if vas.Items[i].Spec.StorageProviderRef == nil {
				reqs = append(reqs, machineOf(&vas.Items[i])...)
			}
		}
		return reqs
	})
	// Only its registration matters, never its status.
	registered := builder.WithPredicates(predicate.Funcs{
		UpdateFunc: func(event.UpdateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return false },
	})

	// A Machine that cannot be delegated, or a subject added to one, waits for
	// its provider: any pool or plugin whose capabilities or readiness changed,
	// or whose provider runs (again).
	refusedToo := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		machines := &computev1alpha1.MachineList{}
		if err := r.List(ctx, machines); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range machines.Items {
			if awaitsProvider(&machines.Items[i]) {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&machines.Items[i])})
			}
		}
		return reqs
	})

	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &storagev1alpha1.Volume{}, storagev1alpha1.VolumeHolderField, VolumeHolder); err != nil {
		return fmt.Errorf("indexing the volumes by their holder: %w", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named("instance").
		For(&computev1alpha1.Machine{}).
		Watches(&computev1alpha1.Machine{}, toWaiting, leaves).
		Watches(&runtimev1alpha1.MachineInstance{}, toMachine).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toMachine).
		Watches(&runtimev1alpha1.VolumeAttachment{}, volumeGrantToMachines).
		Watches(&storagev1alpha1.Volume{}, volumeToMachines).
		Watches(&computev1alpha1.MachineClass{}, classToMachines).
		Watches(&networkingv1alpha1.NetworkAttachmentClass{}, networkClassToMachines).
		Watches(&networkingv1alpha1.NetworkPlugin{}, networkPluginToMachines, registered).
		Watches(&storagev1alpha1.VolumePool{}, volumePoolToMachines, registered).
		Watches(&coordinationv1.Lease{}, refusedToo, builder.WithPredicates(leaseResumed(r.leaseNamespace(), func(l *coordinationv1.Lease) { r.leases.Expiry(l, time.Now()) }))).
		Watches(&networkingv1alpha1.NetworkPlugin{}, refusedToo, builder.WithPredicates(providerChanged())).
		Watches(&storagev1alpha1.VolumePool{}, refusedToo, builder.WithPredicates(providerChanged())).
		Complete(r)
}

// initEpoch sets m's first status.epoch, and the end of its range, upTo, in the same write,
// under EpochFieldManager,
// guarded by m's UID and the resourceVersion it was read at. It records on m
// what it wrote: the pass goes on at that epoch, and its own status apply is
// guarded by the resourceVersion this one answered with.
func (r *Reconciler) initEpoch(ctx context.Context, m *computev1alpha1.Machine, epoch, upTo int64) error {
	status := computeac.MachineStatus().WithEpoch(epoch).WithDelegatedUpToEpoch(upTo)
	obj := computeac.Machine(m.Name, m.Namespace).
		WithUID(m.UID).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(EpochFieldManager), client.ForceOwnership); err != nil {
		return err
	}
	m.Status.Epoch, m.Status.DelegatedUpToEpoch = epoch, upTo
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	return nil
}

// cellNamed returns the ComputeCell name (a migration's hint) by name and
// UID, read past the cache (the first expansion records it, and keeps it:
// a cache that has not seen the cell yet would drop the hint for good),
// nil for no name or no such cell: a hint naming no cell prefers none (the
// lifecycle controller rolls such an offline attempt back).
func (r *Reconciler) cellNamed(ctx context.Context, name string) (*runtimev1alpha1.CellObjectReference, error) {
	if name == "" {
		return nil, nil
	}
	cc := &computev1alpha1.ComputeCell{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: name}, cc); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return &runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}, nil
}

// pruneEpochs deletes m's instances and grants of other epochs than epoch,
// each guarded by its UID (migration spec §3.7.6, §3.8):
//   - below epoch, what the lifecycle controller advanced the Machine past,
//     but not while a live attempt is in progress: its source stays until the
//     Machine runs at its target
//   - above epoch, every epoch an attempt the read shows took (see burned)
//     but keep: a rolled-back target, or an epoch an
//     attempt burned
//
// keep is an epoch that stays in any case: the one that holds the Machine's next place
// (see placeHeld). So does the range that a live migration prepares, also while it rolls
// back and the source's outcome is not known (see KeptTarget).
//
// Grants stay held by their finalizers until each holder let go.
func (r *Reconciler) pruneEpochs(ctx context.Context, m *computev1alpha1.Machine, epoch, keep int64) error {
	st := m.Status.Migration
	keepOlder := computev1alpha1.MigrationActive(st) && st.Mode == computev1alpha1.MigrationModeLive
	keeps := KeptTarget(m) > 0
	objs, err := r.realization(ctx, m)
	if err != nil {
		return err
	}
	for _, obj := range objs {
		e, ok := epochLabel(obj)
		if stale := ok && e != keep && (!keeps || e != PreparedEpoch(m)) && ((e < epoch && !keepOlder) || (e > epoch && burned(m, e))); !stale {
			continue
		}
		if err := r.deleteOnce(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

// epochLabel returns the epoch obj's epoch label names.
func epochLabel(obj client.Object) (int64, bool) {
	e, err := strconv.ParseInt(obj.GetLabels()[runtimev1alpha1.LabelEpoch], 10, 64)
	return e, err == nil
}

// burned reports whether epoch e, above m's, was taken by a migration attempt
// m's status shows: at most its lastAttemptEpoch. Only those are the pass's
// to prune: a Machine read from before an attempt started (a cache behind
// the apiserver) shows none, and must not take its live target for a stale
// epoch.
func burned(m *computev1alpha1.Machine, e int64) bool {
	st := m.Status.Migration
	return st != nil && e <= st.LastAttemptEpoch
}
