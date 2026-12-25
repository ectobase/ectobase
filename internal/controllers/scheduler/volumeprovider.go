// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"fmt"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// VolumeProviderReconciler does for the volume grants what the
// ProviderReconciler does for the network grants: a Pending one of a pool
// whose provider Lease is not live shows ProviderAvailable=False/NoProvider.
type VolumeProviderReconciler struct {
	ProviderReconciler
}

// NoVolumeProvider is NoProvider of a volume grant, whose pool is its label.
func NoVolumeProvider(va *runtimev1alpha1.VolumeAttachment, served bool, namespace string) *metav1.Condition {
	pool := va.Labels[storagev1alpha1.LabelVolumePool]
	if va.Status.Phase != "" || served || pool == "" {
		return nil
	}
	return &metav1.Condition{Type: runtimev1alpha1.ConditionProviderAvailable, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoProvider,
		Message: fmt.Sprintf("no volumeprovider serves pool %q: no live Lease %s/%s", pool, namespace, runtimev1alpha1.VolumeProviderLeaseName(pool))}
}

func (r *VolumeProviderReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := r.Get(ctx, req.NamespacedName, va); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	have := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable)
	if !va.DeletionTimestamp.IsZero() || r.Executions && va.Spec.AssignmentRef == nil || (va.Status.Phase != "" && have == nil) {
		return ctrl.Result{}, nil
	}
	now := r.now()
	served, again, err := r.served(ctx, runtimev1alpha1.VolumeProviderLeaseName(va.Labels[storagev1alpha1.LabelVolumePool]), now)
	if err != nil {
		return ctrl.Result{}, err
	}
	want := NoVolumeProvider(va, served, r.namespace())
	if (want == nil && have == nil) || (want != nil && have != nil && have.Status == want.Status && have.Reason == want.Reason && have.Message == want.Message) {
		return ctrl.Result{RequeueAfter: again}, nil
	}
	status := runtimeac.VolumeAttachmentStatus()
	if want != nil {
		status.WithConditions(metav1ac.Condition().WithType(want.Type).WithStatus(want.Status).WithReason(want.Reason).
			WithMessage(want.Message).WithObservedGeneration(va.Generation).WithLastTransitionTime(metav1.NewTime(now)))
	}
	// An apply without the condition removes it: the manager owns nothing else.
	obj := runtimeac.VolumeAttachment(va.Name, va.Namespace).WithUID(va.UID).WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(ProviderFieldManager), client.ForceOwnership); err != nil {
		return ctrl.Result{}, ignoreGone(fmt.Errorf("applying %s: %w", runtimev1alpha1.ConditionProviderAvailable, err))
	}
	return ctrl.Result{RequeueAfter: again}, nil
}

// SetupWithManager watches the volume grants and the provider Leases.
func (r *VolumeProviderReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("volume-provider-watch").
		For(&runtimev1alpha1.VolumeAttachment{}).
		Watches(&coordinationv1.Lease{}, handler.EnqueueRequestsFromMapFunc(r.grantsOfLease)).
		Complete(r)
}

// grantsOfLease returns the volume grants of a provider Lease's pool that
// its liveness can change (see ProviderReconciler.grantsOfLease).
func (r *VolumeProviderReconciler) grantsOfLease(ctx context.Context, obj client.Object) []reconcile.Request {
	pool, ok := strings.CutPrefix(obj.GetName(), runtimev1alpha1.VolumeProviderLeaseName(""))
	if obj.GetNamespace() != r.namespace() || !ok {
		return nil
	}
	grants := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, grants, client.MatchingLabels{storagev1alpha1.LabelVolumePool: pool}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "listing the volume grants of a provider Lease", "lease", client.ObjectKeyFromObject(obj), "pool", pool)
		return nil
	}
	var reqs []reconcile.Request
	for i := range grants.Items {
		va := &grants.Items[i]
		if va.Status.Phase == "" || meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable) != nil {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(va)})
		}
	}
	return reqs
}
