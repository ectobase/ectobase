// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellproviders

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// ReportFieldManager is the field manager of the central reports' spec.
const ReportFieldManager = "ectobase-provider-reports"

// Reports are the central HostProviderStatus objects a cell's hosts get
// (design §4.26, plan B PR.4): one per Host incarnation the cell lists on
// its ComputeCell (status.hosts, its broker's) and central provider it
// applies (status.providers, central's projection), named
// HostProviderStatusName, labelled with the cell's pool, by which the cell
// reads them, and with the provider (a pool's
// storage.ectobase.dev/volume-pool, a plugin's runtime.ectobase.dev/provider),
// by which the provider selects them, with the host's addresses. A cell's broker creates nothing in
// central: central makes its reports, from its own ComputeCell only, so a
// cell names no other cell's host or provider.
func Reports(cc *computev1alpha1.ComputeCell) []runtimev1alpha1.HostProviderStatus {
	var out []runtimev1alpha1.HostProviderStatus
	for _, h := range cc.Status.Hosts {
		for _, p := range cc.Status.Providers {
			kind := runtimev1alpha1.ProviderKind(p.Kind)
			labels := map[string]string{runtimev1alpha1.LabelPool: cc.Spec.Pool}
			switch kind {
			case runtimev1alpha1.ProviderVolumePool:
				labels[storagev1alpha1.LabelVolumePool] = p.Name
			case runtimev1alpha1.ProviderNetworkPlugin:
				labels[runtimev1alpha1.LabelProvider] = p.Name
			}
			out = append(out, runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{
					Name:   runtimev1alpha1.HostProviderStatusName(h.UID, kind, p.UID),
					Labels: labels,
				},
				Spec: runtimev1alpha1.HostProviderStatusSpec{
					HostRef:           runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID},
					ProviderRef:       runtimev1alpha1.ProviderReference{Kind: kind, Name: p.Name, UID: p.UID},
					Addresses:         slices.Clone(h.Addresses),
					ReadinessRequired: p.ReadinessRequired,
				},
			})
		}
	}
	return out
}

// ReportReconciler keeps each cell's central reports: it creates the
// missing ones, keeps their addresses, and deletes those of a host
// incarnation or provider the cell no longer lists. It never writes a
// report's status, which is its provider's.
type ReportReconciler struct {
	client.Client
}

func (r *ReportReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cc := &computev1alpha1.ComputeCell{}
	if err := r.Get(ctx, req.NamespacedName, cc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	have := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.List(ctx, have, client.MatchingLabels{runtimev1alpha1.LabelPool: cc.Spec.Pool}); err != nil {
		return ctrl.Result{}, err
	}
	stored := map[string]*runtimev1alpha1.HostProviderStatus{}
	for i := range have.Items {
		stored[have.Items[i].Name] = &have.Items[i]
	}
	want := Reports(cc)
	if !cc.DeletionTimestamp.IsZero() {
		want = nil
	}
	keep := map[string]bool{}
	for i := range want {
		w := &want[i]
		keep[w.Name] = true
		cur, ok := stored[w.Name]
		switch {
		case !ok:
			if err := r.Create(ctx, w, client.FieldOwner(ReportFieldManager)); client.IgnoreAlreadyExists(err) != nil {
				return ctrl.Result{}, fmt.Errorf("creating report %s: %w", w.Name, err)
			}
		case !equality.Semantic.DeepEqual(cur.Spec.Addresses, w.Spec.Addresses) || cur.Spec.ReadinessRequired != w.Spec.ReadinessRequired:
			cur.Spec.Addresses, cur.Spec.ReadinessRequired = w.Spec.Addresses, w.Spec.ReadinessRequired
			if err := r.Update(ctx, cur, client.FieldOwner(ReportFieldManager)); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, fmt.Errorf("updating report %s: %w", w.Name, err)
			}
		}
	}
	for name, cur := range stored {
		if keep[name] {
			continue
		}
		if err := r.Delete(ctx, cur, client.Preconditions{UID: &cur.UID}); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, fmt.Errorf("deleting report %s: %w", name, err)
		}
	}
	return ctrl.Result{}, nil
}

// SetupWithManager registers the reconciler: a cell's reports follow its
// ComputeCell, and a report changed or deleted by anyone else is put back.
func (r *ReportReconciler) SetupWithManager(mgr ctrl.Manager) error {
	toCell := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		pool := obj.GetLabels()[runtimev1alpha1.LabelPool]
		cells := &computev1alpha1.ComputeCellList{}
		if pool == "" || r.List(ctx, cells) != nil {
			return nil
		}
		var reqs []reconcile.Request
		for _, c := range cells.Items {
			if c.Spec.Pool == pool {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: c.Name}})
			}
		}
		return reqs
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("cell-provider-reports").
		For(&computev1alpha1.ComputeCell{}).
		Watches(&runtimev1alpha1.HostProviderStatus{}, toCell).
		Complete(r)
}
