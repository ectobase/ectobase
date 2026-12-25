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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// classRetry is how soon a Machine is reconciled again while an interface
// has no NetworkAttachmentClass, or no registered plugin, to resolve it. The
// watch of either brings the pass that follows its creation; this is the fallback.
const classRetry = time.Minute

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
	// APIReader reads past the cache: the SingleWriter check and the Volume's
	// epoch counter must see the apiserver's current state. SetupWithManager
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
	m := &computev1alpha1.Machine{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !m.DeletionTimestamp.IsZero() && !EpochReleased(m) {
		// The lifecycle controller releases its epoch, once its guest has
		// stopped, or ends its delegation.
		return ctrl.Result{}, r.stop(ctx, m)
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
		delegated, err := r.startsDelegated(ctx, m)
		if err != nil {
			return ctrl.Result{}, err
		}
		if delegated {
			if res, started, err := r.startDelegated(ctx, m); err != nil || !started {
				return res, err
			}
		} else if held, err := r.hold(ctx, m); err != nil || !held {
			return ctrl.Result{RequeueAfter: epochRetry}, err
		} else if err := r.initEpoch(ctx, m, epoch, 0); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				// A stale read of the Machine, or a Machine gone: look again.
				return ctrl.Result{RequeueAfter: epochRetry}, nil
			}
			return ctrl.Result{}, fmt.Errorf("initialising the machine's epoch: %w", err)
		}
	}

	if Delegated(m) {
		return r.delegated(ctx, m)
	}
	if EpochReleased(m) {
		var current *runtimev1alpha1.MachineInstance
		if found {
			current = existing
		}
		return r.gone(ctx, m, current)
	}
	if held, err := r.hold(ctx, m); err != nil || !held {
		return ctrl.Result{RequeueAfter: epochRetry}, err
	}

	// A pass that reads the lifecycle controller's Fence of this epoch grants
	// nothing new at it: the Fence would not cut it off. The epoch's next does.
	// That keeps such grants few, and is no guarantee: a pass that read no Fence
	// just before there was one still makes its grants. Nobody writes beside
	// them, and they end, as is enforced elsewhere:
	//   - the next epoch's hosts may write to a volume only once every grant at a
	//     lower volume epoch is released or fenced, and a network takes no lower
	//     epoch after a higher one (the ERI's AuthorizeHost and Commit)
	//   - they go with the epoch (pruneEpochs), and the Fence of a later one
	//     covers what is left of them (lifecycle.CoversEpoch)
	//
	// The status is frozen, but for an earlier epoch's state and host, which an
	// epoch fenced right after the advance would otherwise keep showing.
	if fenced, err := r.fenced(ctx, m, epoch); err != nil {
		return ctrl.Result{}, err
	} else if fenced {
		if err := r.pruneEpochs(ctx, m, epoch, KeptTarget(m)); err != nil {
			return ctrl.Result{}, err
		}
		var current *runtimev1alpha1.MachineInstance
		if found {
			current = existing
		}
		return r.applyStatus(ctx, ProjectFenced(m, current))
	}
	if found && !existing.DeletionTimestamp.IsZero() {
		// Somebody deleted it. It is made anew once it is gone, with its grants.
		return r.applyStatus(ctx, ProjectFenced(m, existing))
	}
	opts, err := r.activeOptions(ctx, m, epoch, existing, found)
	if err != nil {
		return ctrl.Result{}, err
	}
	var volumes machineVolumes
	var stop *ctrl.Result
	var nothingNew bool
	if found {
		if volumes, nothingNew, err = r.shown(ctx, m, epoch, existing, opts); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !nothingNew {
		if ok, err := r.expandable(ctx, m); err != nil {
			return ctrl.Result{}, err
		} else if !ok {
			return ctrl.Result{RequeueAfter: epochRetry}, nil // the cache catches up
		}
		volumes, stop, err = r.expand(ctx, m, epoch, existing, found, opts)
	}
	// An interface without a class to resolve it ends the expansion before
	// any grant is applied, but not the pass: the Machine shows it, and the
	// class's watch (or classRetry) brings the next one.
	noClass := classNotFound(ctx, err)
	if noClass != nil {
		err = nil
	}
	if err != nil || stop != nil {
		return orZero(stop), err
	}
	// A live target that cannot be expanded (its name held by an earlier
	// incarnation, an error) holds back nothing of the current epoch: its
	// pruning and its status projection go on, and the target's outcome ends
	// the pass.
	var targetStop *ctrl.Result
	var targetErr error
	if target := MigrationTarget(m); target > 0 {
		var source *runtimev1alpha1.MachineInstance
		if found {
			source = existing
		}
		targetStop, targetErr = r.expandTarget(ctx, m, target, source)
		// A target copies the current epoch's grants, so a class it misses
		// the current epoch misses too, and NetworkReady shows that.
		if classNotFound(ctx, targetErr) != nil {
			targetStop, targetErr = &ctrl.Result{RequeueAfter: classRetry}, nil
		}
	}

	// The current epoch is applied: what the lifecycle controller advanced
	// the Machine past goes once no migration needs it, and so does every
	// epoch above it but a live migration's target.
	if err := r.pruneEpochs(ctx, m, epoch, KeptTarget(m)); err != nil {
		return ctrl.Result{}, err
	}

	// Machine.status projects the current-epoch instance. The instance was
	// read before the apply above; its status changes re-enqueue the Machine
	// through the instance watch.
	var current *runtimev1alpha1.MachineInstance
	if found {
		current = existing
	}
	if noClass != nil {
		// The pass granted nothing: VolumesReady stays as the Machine shows it.
		if res, err := r.applyStatus(ctx, projectStatus(m, current, nil, ClassNotFound(noClass), nil, metav1.Now())); err != nil || res.RequeueAfter > 0 {
			return res, err
		}
		if targetErr != nil {
			return ctrl.Result{}, targetErr
		}
		if targetStop != nil && targetStop.RequeueAfter > 0 && targetStop.RequeueAfter < classRetry {
			return *targetStop, nil
		}
		return ctrl.Result{RequeueAfter: classRetry}, nil
	}
	ofEpoch := client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID), runtimev1alpha1.LabelEpoch: strconv.FormatInt(epoch, 10)}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing the epoch's network grants: %w", err)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing the epoch's volume grants: %w", err)
	}
	volumesReady := VolumesReady(volumes.issues)
	if c := VolumesUnserved(vols.Items); c != nil && len(volumes.issues) == 0 {
		volumesReady = *c
	}
	if res, err := r.applyStatus(ctx, ProjectStatusWith(m, current, volumesReady, NetworkReady(nets.Items), VolumesAuthorized(vols.Items, epoch), metav1.Now())); err != nil || res.RequeueAfter > 0 {
		return res, err
	}
	if targetErr != nil || targetStop != nil {
		return orZero(targetStop), targetErr
	}

	if volumes.foreign {
		return ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	return ctrl.Result{}, nil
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

// orZero is the result res points at, or none.
func orZero(res *ctrl.Result) ctrl.Result {
	if res == nil {
		return ctrl.Result{}
	}
	return *res
}

// expand applies m's instance at epoch with opts and the class it inherits
// (see resolveClass), and its grants, held in the mode opts' role asks for,
// then prunes the grants of that epoch it no longer wants. It returns what
// it decided for the Machine's volumes, or a result to end the pass with
// while an earlier incarnation holds a name or a Volume changed under it. With a
// reservation in opts it applies the instance alone.
func (r *Reconciler) expand(ctx context.Context, m *computev1alpha1.Machine, epoch int64, existing *runtimev1alpha1.MachineInstance, found bool, opts InstanceOptions) (machineVolumes, *ctrl.Result, error) {
	class, err := r.resolveClass(ctx, m, epoch, existing, found)
	if err != nil {
		return machineVolumes{}, nil, err
	}
	if opts.Without, err = r.leaving(ctx, m, epoch, opts); err != nil {
		return machineVolumes{}, nil, err
	}
	inst := ExpandInstanceWith(m, epoch, class, opts).WithFinalizers(runtimev1alpha1.FinalizerGrants)
	if opts.Reservation != nil {
		if err := reserve(inst, m, epoch, opts.Reservation); err != nil {
			return machineVolumes{}, nil, err
		}
	}
	if err := r.Apply(ctx, inst, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return machineVolumes{}, nil, fmt.Errorf("applying machine instance %s: %w", *inst.Name, err)
	}
	if opts.Reservation != nil {
		return machineVolumes{}, nil, nil // it only holds a place yet
	}

	// A network grant of an earlier incarnation stops the pass before any
	// volume epoch is taken: an epoch taken for a pass that applies no
	// attachment would be a gap, one per retry.
	for _, iface := range m.Spec.Interfaces {
		name := GrantName(m, epoch, iface.Name)
		if foreign, err := r.heldByOther(ctx, &runtimev1alpha1.NetworkAttachment{}, client.ObjectKey{Namespace: m.Namespace, Name: name}, m.UID, *inst.UID); err != nil {
			return machineVolumes{}, nil, err
		} else if foreign {
			ctrl.LoggerFrom(ctx).Info("grant belongs to an earlier incarnation of this Machine or of its instance; waiting for its removal", "grant", name)
			return machineVolumes{}, &ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
	}

	// What the network grants pin is resolved before any volume epoch is
	// taken, for the same reason: a missing class (a *ClassNotFoundError)
	// ends the expansion here, and no grant of the epoch is applied or pruned.
	networks, err := r.networks(ctx, m, epoch)
	if err != nil {
		return machineVolumes{}, nil, err
	}

	volumes, err := r.volumeGrants(ctx, m, epoch)
	if errors.Is(err, errEpochRace) {
		return machineVolumes{}, &ctrl.Result{RequeueAfter: epochRetry}, nil
	}
	if err != nil {
		return machineVolumes{}, nil, err
	}

	mode := runtimev1alpha1.GrantModeActive
	if opts.Role == runtimev1alpha1.RoleMigrationTarget {
		mode = runtimev1alpha1.GrantModeMigrationTarget
	}
	// Apply decodes the server response into inst, so its UID is now known.
	nets, vols := ExpandGrantsWith(m, epoch, *inst.UID, volumes.grants, networks, mode)
	keepNets, keepVols := sets.New[string](), sets.New[string]()
	for _, na := range nets {
		if err := r.Apply(ctx, na, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return machineVolumes{}, nil, fmt.Errorf("applying network attachment %s: %w", *na.Name, err)
		}
		keepNets.Insert(*na.Name)
	}
	for _, va := range vols {
		if foreign, err := r.heldByOther(ctx, &runtimev1alpha1.VolumeAttachment{}, client.ObjectKey{Namespace: m.Namespace, Name: *va.Name}, m.UID, *inst.UID); err != nil {
			return machineVolumes{}, nil, err
		} else if foreign {
			ctrl.LoggerFrom(ctx).Info("grant belongs to an earlier incarnation of this Machine or of its instance; waiting for its removal", "grant", *va.Name)
			return machineVolumes{}, &ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
		if err := r.Apply(ctx, va, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			if va.UID != nil && (apierrors.IsConflict(err) || apierrors.IsNotFound(err)) {
				// The attachment the cache showed is gone; the cache catching
				// up gives its volume a new one, under the next epoch.
				return machineVolumes{}, &ctrl.Result{RequeueAfter: epochRetry}, nil
			}
			return machineVolumes{}, nil, fmt.Errorf("applying volume attachment %s: %w", *va.Name, err)
		}
		keepVols.Insert(*va.Name)
	}
	if err := r.prune(ctx, m, epoch, keepNets, keepVols); err != nil {
		return machineVolumes{}, nil, err
	}
	return volumes, nil, nil
}

// GaveBack reports whether a's cell gave the Machine back, as no host there takes it: the
// cell does not start it any more, and nothing of it runs there. again: every cell in which
// central sees room has done so since the last time that this was so, a's for the second
// time, as central found no other for it. A new round of all of them begins then.
func GaveBack(a *runtimev1alpha1.MachineInstance) (given, again bool) {
	given = a != nil && a.Spec.CellRef != nil && a.Status.Execution != nil && a.Status.Execution.GivenBack()
	return given, given && slices.Contains(a.Spec.AvoidCells, a.Spec.CellRef.Name)
}

// activeOptions are the options of m's Active instance at epoch: what its
// first expansion decided (the cell to prefer, the hint host, a former live
// target's migration group) is kept; at its first expansion the cell is the
// epoch below's, and after a live migration that did not bring the guest's memory along
// (MemoryDropped) also the host, where the Machine moved to. Its power is Off while an
// offline migration stops it, and while a stop is not over (see staysOff). A live target
// gets what its source's host said of the guest's writes in the write that turns it Active
// (see durableWrites).
func (r *Reconciler) activeOptions(ctx context.Context, m *computev1alpha1.Machine, epoch int64, existing *runtimev1alpha1.MachineInstance, found bool) (InstanceOptions, error) {
	opts := InstanceOptions{Role: runtimev1alpha1.RoleActive, PowerOff: StopsToMove(m)}
	if found {
		opts.PowerOff = opts.PowerOff || StaysOff(existing)
		opts.PreviousCell = existing.Spec.PreviousCellRef
		if ref := existing.Spec.TargetHostRef; ref != nil {
			opts.TargetHost = ref.Name
		}
		opts.MigrationGroup = existing.Spec.MigrationGroup
		opts.ReceiveAttemptID = receiveAttempt(existing)
		opts.DurableWrites = durableWrites(m, existing)
		if Delegated(m) {
			opts.AvoidCells = existing.Spec.AvoidCells
		}
		return opts, nil
	}
	var reader client.Reader = r.Client
	if Delegated(m) {
		reader = r.APIReader // the last word of the cell before counts
	}
	prev, err := instanceBelow(ctx, reader, m, epoch)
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
	if c := meta.FindStatusCondition(prev.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil &&
		c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonMemoryDropped {
		opts.TargetHost = prev.Status.Host
	}
	return opts, nil
}

// expandTarget expands the target epoch target of m's migration (migration spec
// §3.2), whose source epoch's instance is source (nil while the cache shows
// none). It holds a place first, with nothing granted to it
// (spec.reservation): what does not fit anywhere is known before the source is
// touched. A live migration's target, of role MigrationTarget, gets its grants,
// in that mode and at new volume epochs, once it has its host. An offline one's
// is Active from the start, and gets them when the Machine's epoch reaches it
// (see activeOptions): before, the source has them. That of a delegated Machine never
// gets any: the first run of the next range takes its place (see prepare).
//
// Its first expansion records the source host's migration group for a live one,
// which the host scheduler matches, the cell to prefer (the hint, else the
// source's), and the hint host. Nothing is expanded until the source's group is
// known: its reflection enqueues the Machine.
func (r *Reconciler) expandTarget(ctx context.Context, m *computev1alpha1.Machine, target int64, source *runtimev1alpha1.MachineInstance) (*ctrl.Result, error) {
	existing := &runtimev1alpha1.MachineInstance{}
	found, err := r.lookup(ctx, existing, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, target)})
	if err != nil {
		return nil, err
	}
	if found && !ownedBy(existing, m.UID) {
		ctrl.LoggerFrom(ctx).Info("instance belongs to an earlier incarnation of this Machine; waiting for its removal", "instance", existing.Name)
		return &ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	if found && !existing.DeletionTimestamp.IsZero() {
		return nil, nil // see Reconcile
	}
	st := m.Status.Migration
	live := st.Mode == computev1alpha1.MigrationModeLive
	opts := InstanceOptions{Role: runtimev1alpha1.RoleActive}
	if live {
		opts.Role = runtimev1alpha1.RoleMigrationTarget
	}
	switch {
	case found:
		opts.MigrationGroup = existing.Spec.MigrationGroup
		opts.ReceiveAttemptID = receiveAttempt(existing)
		opts.PreviousCell = existing.Spec.PreviousCellRef
		opts.AvoidCells = existing.Spec.AvoidCells
		if ref := existing.Spec.TargetHostRef; ref != nil {
			opts.TargetHost = ref.Name
		}
		if !live && existing.Spec.Reservation == nil {
			return nil, nil // the epoch reached it, which the cache does not show yet
		}
		if !live || Delegated(m) || existing.Status.HostRef == nil {
			opts.Reservation = existing.Spec.Reservation
		}
	case source == nil || live && source.Status.HostMigrationGroup == "":
		return nil, nil
	default:
		if live {
			opts.MigrationGroup, opts.ReceiveAttemptID = source.Status.HostMigrationGroup, st.AttemptID
		}
		opts.TargetHost = st.TargetHost
		if st.Unplaced != nil {
			opts.AvoidCells = st.Unplaced.AvoidCells
		}
		hint, err := r.cellNamed(ctx, st.TargetCell)
		if err != nil {
			return nil, err
		}
		opts.PreviousCell = hint
		switch {
		case hint != nil:
		case st.Trigger == computev1alpha1.MigrationTriggerDrain && Delegated(m):
			// Its cell has no place for it, and the scheduler does not ask it for one.
		default:
			opts.PreviousCell = source.Spec.CellRef
		}
		if opts.Reservation, err = r.reservation(ctx, m); err != nil {
			return nil, err
		}
	}
	volumes, stop, err := r.expand(ctx, m, target, existing, found, opts)
	if err != nil || stop != nil {
		return stop, err
	}
	if volumes.foreign {
		return &ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	return nil, nil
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

// heldByOther reports whether the grant named key exists and belongs to a
// different Machine UID — an earlier incarnation of this Machine that
// garbage collection has not removed yet, which must not be force-applied
// (that would silently adopt it) — or names an earlier instance of it: an
// instance deleted and applied again under the same name has a new UID, and
// a grant's spec.instanceUID is immutable, so its apply would be refused
// until garbage collection removed the old grant.
func (r *Reconciler) heldByOther(ctx context.Context, grant client.Object, key client.ObjectKey, machineUID, instanceUID types.UID) (bool, error) {
	found, err := r.lookup(ctx, grant, key)
	if err != nil || !found {
		return false, err
	}
	var named types.UID
	switch g := grant.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		named = g.Spec.InstanceUID
	case *runtimev1alpha1.VolumeAttachment:
		named = g.Spec.InstanceUID
	}
	return !ownedBy(grant, machineUID) || (named != "" && named != instanceUID), nil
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

	return ctrl.NewControllerManagedBy(mgr).
		Named("instance").
		For(&computev1alpha1.Machine{}).
		Watches(&runtimev1alpha1.MachineInstance{}, toMachine).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toMachine).
		Watches(&runtimev1alpha1.VolumeAttachment{}, volumeGrantToMachines).
		Watches(&storagev1alpha1.Volume{}, volumeToMachines).
		Watches(&computev1alpha1.MachineClass{}, classToMachines).
		Watches(&networkingv1alpha1.NetworkAttachmentClass{}, networkClassToMachines).
		Watches(&networkingv1alpha1.NetworkPlugin{}, networkPluginToMachines, registered).
		Watches(&storagev1alpha1.VolumePool{}, volumePoolToMachines, registered).
		Watches(&coordinationv1.Lease{}, refusedToo, builder.WithPredicates(leaseResumed(r.leaseNamespace()))).
		Watches(&networkingv1alpha1.NetworkPlugin{}, refusedToo, builder.WithPredicates(providerChanged())).
		Watches(&storagev1alpha1.VolumePool{}, refusedToo, builder.WithPredicates(providerChanged())).
		Complete(r)
}

// initEpoch sets m's first status.epoch, and with a delegated one the end of
// its range (upTo, else 0) in the same write, under EpochFieldManager,
// guarded by m's UID and the resourceVersion it was read at. It records on m
// what it wrote: the pass goes on at that epoch, and its own status apply is
// guarded by the resourceVersion this one answered with.
func (r *Reconciler) initEpoch(ctx context.Context, m *computev1alpha1.Machine, epoch, upTo int64) error {
	status := computeac.MachineStatus().WithEpoch(epoch)
	if upTo != 0 {
		status.WithDelegatedUpToEpoch(upTo)
	}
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
//     attempt burned; a rollback keeps its target while the source's outcome
//     for the endpoint it was handed is not known
//
// keep is an epoch that stays in any case: that target, or the one that holds a
// delegated Machine's next place (see placeHeld). So does the range that a live
// migration prepares, as long as its target may.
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

// receiveAttempt is the attempt the target inst receives (see
// InstanceOptions.ReceiveAttemptID), "" for none. It never changes, so an
// expansion keeps what the instance shows.
func receiveAttempt(inst *runtimev1alpha1.MachineInstance) string {
	if inst.Spec.Migration == nil {
		return ""
	}
	return inst.Spec.Migration.ReceiveAttemptID
}

// durableWrites is what inst, the instance of m's current epoch, is to show of
// its source's guest's writes: what m's attempt recorded with its commit while
// inst is still its target, and what it shows once it is Active.
func durableWrites(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) bool {
	if inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
		st := m.Status.Migration
		return st != nil && st.TargetEpoch == inst.Spec.Epoch && st.DurableWrites
	}
	return inst.Spec.Migration != nil && inst.Spec.Migration.DurableWrites
}
