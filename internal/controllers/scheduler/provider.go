// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"fmt"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/liveness"
)

// ProviderFieldManager writes a grant's ProviderAvailable condition.
const ProviderFieldManager = "ectobase-provider-watch"

// NoProvider returns the ProviderAvailable condition a network grant gets
// (network-plugins spec §4.3): False/NoProvider while it is Pending (no
// provider set its phase) and served is false (no live provider Lease
// in namespace names its plugin), and nil otherwise, which removes it.
func NoProvider(na *runtimev1alpha1.NetworkAttachment, served bool, namespace string) *metav1.Condition {
	if na.Status.Phase != "" || served {
		return nil
	}
	msg := "the grant names no network plugin"
	if na.Spec.PluginName() != "" {
		msg = fmt.Sprintf("no networkprovider serves plugin %q: no live Lease %s/%s", na.Spec.PluginName(), namespace, runtimev1alpha1.ProviderLeaseName(na.Spec.PluginName()))
	}
	return &metav1.Condition{Type: runtimev1alpha1.ConditionProviderAvailable, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoProvider, Message: msg}
}

// ProviderReconciler marks the network grants whose plugin no
// networkprovider serves (see NoProvider), under ProviderFieldManager, and
// clears the mark once one does or the grant moved on. A Lease's renewals
// are timed by the local clock (liveness.Observer).
type ProviderReconciler struct {
	client.Client
	// LeaseNamespace holds the provider Leases. Default
	// runtimev1alpha1.DefaultProviderLeaseNamespace.
	LeaseNamespace string
	// Executions, in a cell, is for the grants of its executions alone, which a provider
	// serves there. Every other copy is served over central, and marked there.
	Executions bool
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	leases liveness.Observer
}

func (r *ProviderReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := r.Get(ctx, req.NamespacedName, na); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !na.DeletionTimestamp.IsZero() || r.Executions && na.Spec.AssignmentRef == nil {
		return ctrl.Result{}, nil
	}
	now := r.now()
	served, again := false, time.Duration(0)
	if na.Spec.PluginName() != "" {
		var err error
		if served, again, err = r.served(ctx, runtimev1alpha1.ProviderLeaseName(na.Spec.PluginName()), now); err != nil {
			return ctrl.Result{}, err
		}
		if na.Status.Phase != "" {
			again = 0
		}
	}
	want := NoProvider(na, served, r.namespace())
	have := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable)
	switch {
	case want == nil && have == nil:
		return ctrl.Result{RequeueAfter: again}, nil
	case want != nil && have != nil && have.Status == want.Status && have.Reason == want.Reason && have.Message == want.Message:
		return ctrl.Result{RequeueAfter: again}, nil
	}
	status := runtimeac.NetworkAttachmentStatus()
	if want != nil {
		status.WithConditions(metav1ac.Condition().WithType(want.Type).WithStatus(want.Status).WithReason(want.Reason).
			WithMessage(want.Message).WithObservedGeneration(na.Generation).WithLastTransitionTime(metav1.NewTime(now)))
	}
	// An apply without the condition removes it: the manager owns nothing else.
	obj := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(ProviderFieldManager), client.ForceOwnership); err != nil {
		return ctrl.Result{}, ignoreGone(fmt.Errorf("applying %s: %w", runtimev1alpha1.ConditionProviderAvailable, err))
	}
	return ctrl.Result{RequeueAfter: again}, nil
}

// served reports whether the provider Lease name is live at now and, when it
// is, how long after now it would lapse.
func (r *ProviderReconciler) served(ctx context.Context, name string, now time.Time) (bool, time.Duration, error) {
	lease := &coordinationv1.Lease{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: r.namespace(), Name: name}, lease); err != nil {
		if apierrors.IsNotFound(err) {
			return false, 0, nil
		}
		return false, 0, fmt.Errorf("reading the provider Lease: %w", err)
	}
	if !r.leases.Live(lease, now) {
		return false, 0, nil
	}
	return true, r.leases.Next(lease, now, 0), nil
}

func (r *ProviderReconciler) namespace() string {
	if r.LeaseNamespace != "" {
		return r.LeaseNamespace
	}
	return runtimev1alpha1.DefaultProviderLeaseNamespace
}

func (r *ProviderReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager watches the network grants, and the provider Leases.
// Every event of a Lease, a renewal every 10s included, wakes the grants of
// its plugin it can change (see grantsOfLease). A renewal is not filtered
// out: a predicate passing only revivals would advance the Observer from
// the event handler, for little gain, as the grants woken are few. A Lease
// that stops renewing sends no event: a served Pending grant is looked at
// again when its Lease would lapse (RequeueAfter).
func (r *ProviderReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("network-provider-watch").
		For(&runtimev1alpha1.NetworkAttachment{}).
		Watches(&coordinationv1.Lease{}, handler.EnqueueRequestsFromMapFunc(r.grantsOfLease)).
		Complete(r)
}

// grantsOfLease returns the network grants of the plugin of a provider
// Lease that its liveness can change: those still Pending, and those that
// carry ProviderAvailable, which a provider moved on since and whose mark
// must go. A grant a provider moved on without the mark has nothing to
// change, so a renewal does not wake every grant of the plugin. The List is
// by label, from the cache.
func (r *ProviderReconciler) grantsOfLease(ctx context.Context, obj client.Object) []reconcile.Request {
	plugin, ok := strings.CutPrefix(obj.GetName(), runtimev1alpha1.ProviderLeaseName(""))
	if obj.GetNamespace() != r.namespace() || !ok {
		return nil
	}
	grants := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, grants, client.MatchingLabels{runtimev1alpha1.LabelProvider: plugin}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "listing the network grants of a provider Lease", "lease", client.ObjectKeyFromObject(obj), "plugin", plugin)
		return nil
	}
	var reqs []reconcile.Request
	for i := range grants.Items {
		na := &grants.Items[i]
		if na.Status.Phase != "" && meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable) == nil {
			continue
		}
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(na)})
	}
	return reqs
}
