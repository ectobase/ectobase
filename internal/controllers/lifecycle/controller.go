// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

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
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

const (
	// staleRetry is how soon a Machine is looked at again after a status
	// write found it changed since it was read.
	staleRetry = time.Second
	// foreignRetry is how soon a Machine is looked at again while a Fence of
	// an earlier incarnation of it holds the name of its current epoch's.
	foreignRetry = 5 * time.Second
)

// errForeignFence ends a pass that found the Fence name taken by a Fence that
// is not the one of this Machine's epoch: one of an earlier incarnation of
// the Machine (its garbage collection pending), or one naming another epoch.
var errForeignFence = errors.New("a Fence that is not this Machine's epoch's holds the name")

// Reconciler recovers Machines whose current epoch has a trigger (recovery
// spec §5). It runs a single worker. Every step is derived from objects, so
// a retry or a second trigger at the same epoch is a no-op.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache: a Fence is derived from what the
	// apiserver shows, and only for the Machine's current epoch.
	// SetupWithManager defaults it to the manager's.
	APIReader client.Reader
}

// Reconcile drives one Machine at its current epoch N, one step per pass:
//  1. release: drop the broker's hold on the terminating grants of every
//     epoch a Complete Fence covers
//  2. without a trigger: report Recovered once epoch N runs
//  3. with one, per the policy table: report AwaitingOperator; or create the
//     Fence of N and report Fencing; or, once every enforcer reported,
//     mark the Fence Complete; then hold (AwaitingOperator) or advance the
//     Machine to N+1 (Advancing)
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &computev1alpha1.Machine{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !m.DeletionTimestamp.IsZero() || m.Status.Epoch == 0 {
		return ctrl.Result{}, nil
	}
	if err := r.releaseFenced(ctx, m); err != nil {
		return ctrl.Result{}, err
	}

	epoch := m.Status.Epoch
	inst, err := r.currentInstance(ctx, m, epoch)
	if err != nil {
		return ctrl.Result{}, err
	}
	fence, err := r.fenceOf(ctx, m, epoch)
	if errors.Is(err, errForeignFence) {
		ctrl.LoggerFrom(ctx).Info("waiting for the removal of a Fence of an earlier incarnation", "fence", FenceName(m, epoch))
		return ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	poolLost, err := r.poolLost(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}

	trigger := Trigger(m, inst, fence, poolLost)
	if trigger == "" {
		return r.settle(ctx, m, inst)
	}
	if inst == nil && trigger != runtimev1alpha1.FenceReasonManual {
		// The policy is the epoch's instance's, which neither the cache nor
		// the apiserver shows: nothing is decided without it (the default
		// would advance a Machine whose policy may be Wait or Manual). Its
		// creation enqueues the Machine; the annotation acts regardless.
		ctrl.LoggerFrom(ctx).Info("waiting for the instance of the epoch to decide its recovery", "epoch", epoch, "trigger", trigger)
		return ctrl.Result{}, nil
	}
	action := Decide(PolicyOf(inst), trigger)
	if action == AwaitOperator {
		return r.setRecovery(ctx, m, epoch, AwaitingOperator(epoch, trigger, false))
	}
	if fence == nil {
		created, err := r.createFence(ctx, m, epoch, trigger)
		if errors.Is(err, errForeignFence) {
			return ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
		if err != nil || created == nil {
			return ctrl.Result{}, err
		}
		fence = created
	}
	if !Complete(fence) {
		if missing, failed := Unenforced(fence); len(missing) > 0 || len(failed) > 0 {
			return r.setRecovery(ctx, m, epoch, Fencing(fence))
		}
		// Nothing advances without Complete; the Fence's event brings the
		// next step.
		return ctrl.Result{}, r.complete(ctx, fence)
	}
	if action == FenceThenHold {
		return r.setRecovery(ctx, m, epoch, AwaitingOperator(epoch, trigger, true))
	}
	return r.advance(ctx, m, fence)
}

// advance moves m past the epoch of its Complete Fence f. As a last check
// before the write, it reads f past the cache: the Fence on the server must
// be f, still Complete, and enforced by every enforcer it names. Otherwise
// it reports what the server's Fence waits for, and does not advance.
func (r *Reconciler) advance(ctx context.Context, m *computev1alpha1.Machine, f *runtimev1alpha1.Fence) (ctrl.Result, error) {
	epoch := f.Spec.Epoch
	live := &runtimev1alpha1.Fence{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(f), live); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reading the fence of epoch %d: %w", epoch, err)
	}
	if missing, failed := Unenforced(live); len(missing) > 0 || len(failed) > 0 {
		ctrl.LoggerFrom(ctx).Info("the fence the cache shows Complete is not enforced on the server", "fence", f.Name)
		return r.setRecovery(ctx, m, epoch, Fencing(live))
	}
	if live.UID != f.UID || !Complete(live) || !fenceOfEpoch(live, m, epoch) {
		// The cache is behind the server; its catching up enqueues m again.
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	}
	return r.setRecovery(ctx, m, epoch+1, Advancing(epoch))
}

// currentInstance returns m's instance of epoch, or nil if there is none of
// this Machine at that epoch. It reads the cache, and past it when the cache
// shows none: the instance carries the recovery policy, which must not be
// guessed. An instance is trusted only when its machine-uid label and its
// spec.machineRef.uid are m's and its spec.epoch is epoch.
func (r *Reconciler) currentInstance(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.MachineInstance, error) {
	key := client.ObjectKey{Namespace: m.Namespace, Name: instance.InstanceName(m, epoch)}
	inst := &runtimev1alpha1.MachineInstance{}
	err := r.Get(ctx, key, inst)
	if apierrors.IsNotFound(err) {
		err = r.APIReader.Get(ctx, key, inst)
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if inst.Labels[runtimev1alpha1.LabelMachineUID] != string(m.UID) || inst.Spec.MachineRef.UID != m.UID || inst.Spec.Epoch != epoch {
		return nil, nil
	}
	return inst, nil
}

// fenceOf returns the Fence of m's epoch from the cache, nil if there is
// none, and errForeignFence if the name is taken by a Fence that is not of
// this Machine (its machineRef UID) and this epoch.
func (r *Reconciler) fenceOf(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.Fence, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: FenceName(m, epoch)}, f); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if !fenceOfEpoch(f, m, epoch) {
		return nil, errForeignFence
	}
	return f, nil
}

// fenceOfEpoch reports whether f is the Fence of m's epoch.
func fenceOfEpoch(f *runtimev1alpha1.Fence, m *computev1alpha1.Machine, epoch int64) bool {
	return f.Spec.MachineRef.UID == m.UID && f.Spec.Epoch == epoch
}

// poolLost reports whether inst is placed on a MachinePool that is Lost.
func (r *Reconciler) poolLost(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (bool, error) {
	if inst == nil || inst.Spec.PoolRef == nil {
		return false, nil
	}
	pool := &computev1alpha1.MachinePool{}
	if err := r.Get(ctx, client.ObjectKey{Name: inst.Spec.PoolRef.Name}, pool); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return meta.IsStatusConditionTrue(pool.Status.Conditions, computev1alpha1.ConditionLost), nil
}

// createFence creates the Fence of m's epoch, derived from what the apiserver
// shows: the Machine first, whose status.epoch must still be epoch (a Fence
// is never made for an epoch below the current one, whatever the cache
// says), then the epoch's grants, terminating ones included (they may still
// be published). It returns nil, and creates nothing, when the Machine moved
// on or is gone. A Fence created meanwhile under the name is returned.
func (r *Reconciler) createFence(ctx context.Context, m *computev1alpha1.Machine, epoch int64, reason runtimev1alpha1.FenceReason) (*runtimev1alpha1.Fence, error) {
	live := &computev1alpha1.Machine{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(m), live); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if live.UID != m.UID || live.Status.Epoch != epoch {
		// The cache is behind; catching up enqueues the Machine again.
		return nil, nil
	}
	ofEpoch := client.MatchingLabels{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.APIReader.List(ctx, nets, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return nil, fmt.Errorf("listing the network attachments of epoch %d: %w", epoch, err)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.APIReader.List(ctx, vols, client.InNamespace(m.Namespace), ofEpoch); err != nil {
		return nil, fmt.Errorf("listing the volume attachments of epoch %d: %w", epoch, err)
	}
	fence := FenceFor(live, epoch, reason, nets.Items, vols.Items)
	if err := r.Create(ctx, fence, client.FieldOwner(FieldManager)); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("creating the fence of epoch %d: %w", epoch, err)
		}
		existing := &runtimev1alpha1.Fence{}
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(fence), existing); err != nil {
			return nil, client.IgnoreNotFound(err)
		}
		if !fenceOfEpoch(existing, m, epoch) {
			return nil, errForeignFence
		}
		return existing, nil
	}
	return fence, nil
}

// complete marks f Complete, guarded by its UID: every enforcer it requires
// reported Enforced. A Fence gone, or replaced under its name, is done:
// the replacement is evaluated in a pass of its own.
func (r *Reconciler) complete(ctx context.Context, f *runtimev1alpha1.Fence) error {
	obj := runtimeac.Fence(f.Name, f.Namespace).
		WithUID(f.UID).
		WithStatus(runtimeac.FenceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionComplete).
			WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonEnforced).
			WithMessage("every enforcer enforced the fence").
			WithObservedGeneration(f.Generation).
			WithLastTransitionTime(metav1.Now())))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil &&
		!applyutil.IsGone(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("completing the fence %s: %w", f.Name, err)
	}
	return nil
}

// settle reports Recovered once the Machine's current epoch runs as its
// power asks, if a recovery was reported before and is not Recovered yet.
func (r *Reconciler) settle(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
	if c == nil || c.Status == metav1.ConditionTrue || !Reached(inst) {
		return ctrl.Result{}, nil
	}
	return r.setRecovery(ctx, m, m.Status.Epoch, Recovered(m.Status.Epoch))
}

// setRecovery writes the lifecycle controller's Machine status: epoch and
// the Recovery condition c (see RecoveryStatus). A Machine changed or gone
// since it was read is looked at again shortly: an epoch computed from that
// read must not land.
func (r *Reconciler) setRecovery(ctx context.Context, m *computev1alpha1.Machine, epoch int64, c metav1.Condition) (ctrl.Result, error) {
	obj := RecoveryStatus(m, epoch, c, metav1.Now())
	if obj == nil {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || applyutil.IsGone(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("writing the recovery status of %s: %w", m.Name, err)
	}
	return ctrl.Result{}, nil
}

// releaseFenced drops the broker's finalizer from m's grants that are being
// deleted and that a Complete Fence of m covers (recovery spec §5, step 4;
// see Covers). The Fence stands in for the pool's confirmation that it let
// them go, which a dead pool or host can never give; the volumepoollet then
// unpublishes the fenced holders, which ERI allows. This is how the Volumes
// a dead pool locked are released. A grant of a fenced epoch the Fence does
// not list (created after the Fence was derived) keeps the broker's hold
// until its pool lets it go.
func (r *Reconciler) releaseFenced(ctx context.Context, m *computev1alpha1.Machine) error {
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return fmt.Errorf("listing fences: %w", err)
	}
	for i := range fences.Items {
		f := &fences.Items[i]
		if !Complete(f) || f.Spec.MachineRef.UID != m.UID {
			continue
		}
		covered := client.MatchingLabels{
			runtimev1alpha1.LabelMachineUID: string(m.UID),
			runtimev1alpha1.LabelEpoch:      strconv.FormatInt(f.Spec.Epoch, 10),
		}
		nets := &runtimev1alpha1.NetworkAttachmentList{}
		if err := r.List(ctx, nets, client.InNamespace(m.Namespace), covered); err != nil {
			return fmt.Errorf("listing network attachments: %w", err)
		}
		for j := range nets.Items {
			if !Covers(f, &nets.Items[j]) {
				continue
			}
			if err := r.dropBrokerHold(ctx, &nets.Items[j]); err != nil {
				return err
			}
		}
		vols := &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.List(ctx, vols, client.InNamespace(m.Namespace), covered); err != nil {
			return fmt.Errorf("listing volume attachments: %w", err)
		}
		for j := range vols.Items {
			if !Covers(f, &vols.Items[j]) {
				continue
			}
			if err := r.dropBrokerHold(ctx, &vols.Items[j]); err != nil {
				return err
			}
		}
	}
	return nil
}

// dropBrokerHold drops the broker's finalizer from a grant being deleted,
// standing in for the broker: an apply under the broker's field manager that
// carries only the grant's UID, as the broker's own release does. The
// finalizer is the only field the broker applies on central grants.
func (r *Reconciler) dropBrokerHold(ctx context.Context, grant client.Object) error {
	if grant.GetDeletionTimestamp().IsZero() || !controllerutil.ContainsFinalizer(grant, runtimev1alpha1.FinalizerBroker) {
		return nil
	}
	var apply runtime.ApplyConfiguration
	switch g := grant.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		apply = runtimeac.NetworkAttachment(g.Name, g.Namespace).WithUID(g.UID)
	case *runtimev1alpha1.VolumeAttachment:
		apply = runtimeac.VolumeAttachment(g.Name, g.Namespace).WithUID(g.UID)
	default:
		return fmt.Errorf("the broker holds no %T", grant)
	}
	if err := r.Apply(ctx, apply, client.FieldOwner(broker.FieldManager), client.ForceOwnership); err != nil &&
		!applyutil.IsGone(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("releasing the broker's hold on %s: %w", grant.GetName(), err)
	}
	return nil
}

// SetupWithManager registers the Machine reconciler with a single worker.
// Instances, Fences and grants map to their Machine by its name label; a
// MachinePool maps to the Machines with an instance placed on it.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	toMachine := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		name := obj.GetLabels()[runtimev1alpha1.LabelMachine]
		if name == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
	})
	poolToMachines := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		instances := &runtimev1alpha1.MachineInstanceList{}
		if err := r.List(ctx, instances); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range instances.Items {
			inst := &instances.Items[i]
			name := inst.Labels[runtimev1alpha1.LabelMachine]
			if inst.Spec.PoolRef == nil || inst.Spec.PoolRef.Name != obj.GetName() || name == "" {
				continue
			}
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: inst.Namespace, Name: name}})
		}
		return reqs
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("lifecycle").
		For(&computev1alpha1.Machine{}).
		Watches(&runtimev1alpha1.MachineInstance{}, toMachine).
		Watches(&runtimev1alpha1.Fence{}, toMachine).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toMachine).
		Watches(&runtimev1alpha1.VolumeAttachment{}, toMachine).
		Watches(&computev1alpha1.MachinePool{}, poolToMachines, builder.WithPredicates(lostChanged())).
		WithOptions(controllerOptions()).
		Complete(r)
}

// controllerOptions are the Machine reconciler's controller options: one worker, so
// two passes never decide about one Machine, or two Machines' Fences, at
// once (recovery spec §5).
func controllerOptions() controller.Options {
	return controller.Options{MaxConcurrentReconciles: 1}
}

// lostChanged lets through only the MachinePool events that can change a
// trigger: a pool seen Lost for the first time (a new pool, or the initial
// list after a restart), and an update that changed its Lost condition, its
// status or its lastTransitionTime. Capacity reports, the bulk of a pool's
// updates, enqueue nothing. A pool deleted triggers nothing.
func lostChanged() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			c := lostOf(e.Object)
			return c != nil && c.Status == metav1.ConditionTrue
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			old, cur := lostOf(e.ObjectOld), lostOf(e.ObjectNew)
			if old == nil || cur == nil {
				return old != cur
			}
			return old.Status != cur.Status || !old.LastTransitionTime.Equal(&cur.LastTransitionTime)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// lostOf returns obj's Lost condition if obj is a MachinePool that has one.
func lostOf(obj client.Object) *metav1.Condition {
	pool, ok := obj.(*computev1alpha1.MachinePool)
	if !ok {
		return nil
	}
	return meta.FindStatusCondition(pool.Status.Conditions, computev1alpha1.ConditionLost)
}
