// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"fmt"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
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

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// FieldManager is the server-side-apply field manager of the host scheduler.
const FieldManager = "ectobase-hostscheduler"

// Reconciler binds the instances delivered to a pool cluster to live Hosts of
// their pool. It runs a single worker, so two bindings never race for one
// host's last room.
type Reconciler struct {
	client.Client
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	mu      sync.Mutex
	assumed map[types.UID]assumption
}

// assumption is a binding the scheduler made that its cache may not show yet.
type assumption struct {
	host      string
	resources corev1.ResourceList
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(ctx, req.NamespacedName, inst); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !inst.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	// Binding is sticky: a set hostRef, or one this scheduler assumed, is
	// never changed. Once the cache shows the binding, with its host label,
	// it is not applied again; only a lost label, or a binding the cache
	// does not show yet, is.
	if host, ok := r.binding(inst); ok {
		if inst.Spec.HostRef == nil || inst.Labels[runtimev1alpha1.LabelHost] != host {
			if err := r.bind(ctx, inst, host); err != nil {
				return ctrl.Result{}, ignoreGone(err)
			}
		}
		return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, "bound to host "+host)
	}
	if inst.Spec.PoolRef == nil {
		return ctrl.Result{}, nil
	}

	nets, vols, err := r.grants(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !Bindable(inst, nets, vols) {
		// Grant copy changes re-enqueue the instance.
		return ctrl.Result{}, nil
	}

	pool := inst.Spec.PoolRef.Name
	hosts, err := r.liveHosts(ctx, pool)
	if err != nil {
		return ctrl.Result{}, err
	}
	host, ok := Choose(hosts, inst.Spec.Class.Resources)
	if !ok {
		// Host and Lease changes, and instance deletions, re-enqueue every
		// unbound instance.
		return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit,
			fmt.Sprintf("no live host of pool %s has room for class %s", pool, inst.Spec.Class.Name))
	}
	if err := r.bind(ctx, inst, host); err != nil {
		return ctrl.Result{}, ignoreGone(err)
	}
	r.assume(inst.UID, host, inst.Spec.Class.Resources)
	return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, "bound to host "+host)
}

// grants loads the grant copies inst names, by name. A missing copy is left out.
func (r *Reconciler) grants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (map[string]*runtimev1alpha1.NetworkAttachment, map[string]*runtimev1alpha1.VolumeAttachment, error) {
	nets := map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, nil, fmt.Errorf("reading network attachment copy %s: %w", iface.AttachmentName, err)
		default:
			nets[na.Name] = na
		}
	}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, va)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, nil, fmt.Errorf("reading volume attachment copy %s: %w", vol.AttachmentName, err)
		default:
			vols[va.Name] = va
		}
	}
	return nets, vols, nil
}

// liveHosts returns pool's live hosts with their usage: the instances the
// cache shows bound, plus the bindings this scheduler assumed.
func (r *Reconciler) liveHosts(ctx context.Context, pool string) ([]HostInfo, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := r.List(ctx, hosts, client.MatchingLabels{runtimev1alpha1.LabelPool: pool}); err != nil {
		return nil, fmt.Errorf("listing hosts: %w", err)
	}
	leases := &coordinationv1.LeaseList{}
	if err := r.List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return nil, fmt.Errorf("listing host leases: %w", err)
	}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances); err != nil {
		return nil, fmt.Errorf("listing instances: %w", err)
	}
	return LiveHosts(pool, hosts.Items, leases.Items, r.usage(instances.Items), r.now()), nil
}

// usage is Usage plus the assumed bindings the cache does not show yet. An
// assumption is dropped once the cache shows the binding or the instance is gone.
func (r *Reconciler) usage(instances []runtimev1alpha1.MachineInstance) map[string]corev1.ResourceList {
	used := Usage(instances)
	r.mu.Lock()
	defer r.mu.Unlock()
	present := make(map[types.UID]bool, len(instances))
	for i := range instances {
		present[instances[i].UID] = true
		if instances[i].Spec.HostRef != nil {
			delete(r.assumed, instances[i].UID) // the cache has caught up
		}
	}
	for uid, a := range r.assumed {
		if !present[uid] {
			delete(r.assumed, uid) // the instance is gone
			continue
		}
		AddUsage(used, a.host, a.resources)
	}
	return used
}

// binding returns the host inst is bound to: its hostRef, or else the host
// this scheduler assumed for it.
func (r *Reconciler) binding(inst *runtimev1alpha1.MachineInstance) (string, bool) {
	if inst.Spec.HostRef != nil {
		return inst.Spec.HostRef.Name, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.assumed[inst.UID]
	return a.host, ok
}

func (r *Reconciler) assume(uid types.UID, host string, resources corev1.ResourceList) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.assumed == nil {
		r.assumed = map[types.UID]assumption{}
	}
	r.assumed[uid] = assumption{host: host, resources: resources.DeepCopy()}
}

// bind applies inst's binding to host: spec.hostRef and the host label,
// guarded by inst's UID. The broker's spec apply never includes hostRef, so
// the two field managers never conflict.
func (r *Reconciler) bind(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host string) error {
	binding := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: host}).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.LocalObjectReference().WithName(host)))
	if err := r.Apply(ctx, binding, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("binding instance to host %s: %w", host, err)
	}
	// A first binding bumps metadata.generation; stamp the condition with
	// the generation the apiserver actually assigned.
	if binding.Generation != nil {
		inst.Generation = *binding.Generation
	}
	return nil
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// setHostScheduled applies the HostScheduled condition. It writes nothing when
// the condition, its ObservedGeneration included, is unchanged, and keeps
// lastTransitionTime unless the status flips.
func (r *Reconciler) setHostScheduled(ctx context.Context, inst *runtimev1alpha1.MachineInstance, status metav1.ConditionStatus, reason, message string) error {
	transition := metav1.Now()
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled); c != nil && c.Status == status {
		if c.Reason == reason && c.Message == message && c.ObservedGeneration == inst.Generation {
			return nil
		}
		transition = c.LastTransitionTime
	}
	condition := metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionHostScheduled).
		WithStatus(status).
		WithReason(reason).
		WithMessage(message).
		WithObservedGeneration(inst.Generation).
		WithLastTransitionTime(transition)
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(condition))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("setting %s condition: %w", runtimev1alpha1.ConditionHostScheduled, err))
	}
	return nil
}

// ignoreGone drops the errors of an apply whose object was deleted after it
// was read: the UID precondition makes the apiserver answer 409 Conflict (or
// 404) instead of creating an orphan.
func ignoreGone(err error) error {
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

// SetupWithManager registers the host scheduler with a single worker.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	grantToInstance := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		var instance string
		switch g := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			instance = g.Spec.InstanceName
		case *runtimev1alpha1.VolumeAttachment:
			instance = g.Spec.InstanceName
		}
		if instance == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: instance}}}
	})

	// A host or lease change, or a deleted instance, may make room for any
	// unbound instance.
	unbound := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		instances := &runtimev1alpha1.MachineInstanceList{}
		if err := r.List(ctx, instances); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range instances.Items {
			if instances.Items[i].Spec.HostRef == nil {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&instances.Items[i])})
			}
		}
		return reqs
	})

	inLeaseNamespace := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetNamespace() == r.LeaseNamespace
	})
	deleted := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named("host-scheduler").
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.NetworkAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.VolumeAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.Host{}, unbound).
		Watches(&coordinationv1.Lease{}, unbound, builder.WithPredicates(inLeaseNamespace)).
		Watches(&runtimev1alpha1.MachineInstance{}, unbound, builder.WithPredicates(deleted)).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}
