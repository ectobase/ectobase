// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// The end of a host's generation (M5 contracts, 13.17). A generation is over if the
// hostwatch marked it on the Host, if the Host has another one, or if the Host is
// gone. The hostwatch alone decides that, by a fresh read of the Host. It marks the
// present generation for one of two reasons: somebody ordered its end
// (hosteligibility.OrderedEnd) and the Host is Lost, or a provider refuses it. The mark
// and the return of the host are both conditional writes on the Host, so only one of
// them lands.

// GenerationFieldManager is the field manager of the end of a generation: the mark
// on a Host and the answer on an instance. The applies under FieldManager leave both
// out and would remove them.
const GenerationFieldManager = "ectobase-hostwatch-generation"

// reconcileOrder answers the order that the instance req names carries, once the
// generation is over. An order about a host that is not Lost is void: it stays
// unanswered, and is looked at again when the Host changes.
func (r *Reconciler) reconcileOrder(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(ctx, req.NamespacedName, inst); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ref := hosteligibility.OrderedEnd(inst, inst.Spec.HostRef)
	if ref == nil {
		return ctrl.Result{}, nil
	}
	over, err := r.end(ctx, *ref, hosteligibility.Lost)
	if err != nil || !over {
		return ctrl.Result{}, err
	}
	answer := runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithEndedHostGeneration(ref.Generation))
	if err := r.Status().Apply(ctx, answer, client.FieldOwner(GenerationFieldManager), client.ForceOwnership); client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, fmt.Errorf("answering that generation %s of host %s is over: %w", ref.Generation, ref.Name, err)
	}
	return ctrl.Result{}, nil
}

// reconcileRefusal marks the generation that the report req names shows as ended by
// its provider, whatever the state of the host: the host cannot work under it.
func (r *Reconciler) reconcileRefusal(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	report := &runtimev1alpha1.HostProviderStatus{}
	if err := r.Get(ctx, req.NamespacedName, report); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if report.Status.EndedHostGeneration == "" {
		return ctrl.Result{}, nil
	}
	ref := report.Spec.HostRef
	ref.Generation = report.Status.EndedHostGeneration
	_, err := r.end(ctx, ref, func(*runtimev1alpha1.Host) bool { return true })
	return ctrl.Result{}, err
}

// end reports whether ref's generation is over. If it is still the Host's present
// one, it is marked as ended if may allows that of the Host as it is now.
// The mark lands only on that version of the Host: a host that returned meanwhile
// goes on, and the caller decides anew.
func (r *Reconciler) end(ctx context.Context, ref runtimev1alpha1.HostReference, may func(*runtimev1alpha1.Host) bool) (over bool, err error) {
	host := &runtimev1alpha1.Host{}
	if err := r.reader().Get(ctx, client.ObjectKey{Name: ref.Name}, host); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("reading host %s to end its generation: %w", ref.Name, err)
	}
	switch {
	case hosteligibility.Over(host, ref):
		return true, nil
	case !may(host):
		return false, nil
	}
	mark := r.onHost(host).WithStatus(runtimeac.HostStatus().WithEndedHostGeneration(ref.Generation))
	if err := r.Status().Apply(ctx, mark, client.FieldOwner(GenerationFieldManager), client.ForceOwnership); err != nil {
		return false, fmt.Errorf("ending generation %s of host %s: %w", ref.Generation, ref.Name, err)
	}
	ctrl.LoggerFrom(ctx).Info("ended the generation of a host", "host", ref.Name, "generation", ref.Generation, "lost", hosteligibility.Lost(host))
	return true, nil
}

// setupGenerations registers the two reasons for an end with mgr: the orders, looked
// at again when their Host changes, and the providers' refusals.
func (r *Reconciler) setupGenerations(mgr ctrl.Manager) error {
	toOrders := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, host client.Object) []reconcile.Request {
		list := &runtimev1alpha1.MachineInstanceList{}
		if err := r.List(ctx, list); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "listing the orders to end a host's generation", "host", host.GetName())
			return nil
		}
		var reqs []reconcile.Request
		for i := range list.Items {
			if ref := hosteligibility.OrderedEnd(&list.Items[i], list.Items[i].Spec.HostRef); ref != nil && ref.Name == host.GetName() {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
			}
		}
		return reqs
	})
	// Most writes of a Host are its computelet's reports.
	decisive := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		old, cur := e.ObjectOld.(*runtimev1alpha1.Host), e.ObjectNew.(*runtimev1alpha1.Host)
		return old.UID != cur.UID || hosteligibility.Lost(old) != hosteligibility.Lost(cur) ||
			old.Status.EndedHostGeneration != cur.Status.EndedHostGeneration ||
			!equality.Semantic.DeepEqual(old.Status.HostGeneration, cur.Status.HostGeneration)
	}}
	if err := ctrl.NewControllerManagedBy(mgr).
		Named("hostwatch-generation-orders").
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.Host{}, toOrders, builder.WithPredicates(decisive)).
		Complete(r.tracked(reconcile.Func(r.reconcileOrder))); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("hostwatch-generation-refusals").
		For(&runtimev1alpha1.HostProviderStatus{}).
		Complete(r.tracked(reconcile.Func(r.reconcileRefusal)))
}
