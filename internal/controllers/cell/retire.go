// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// retired is the cell's Retired condition (spec §3.6), only for a cell
// whose lifecycle is Retired (nil otherwise: the condition is removed).
// It is True (Empty) when no MachineInstance, NetworkAttachment or
// VolumeAttachment is on the cell's pool, by its pool label or its
// spec.poolRef (which the label may disagree with), read past the cache:
// retirement releases the cell's principal, so it must not trust a cache
// that lags a placement.
func (r *Reconciler) retired(ctx context.Context, cc *computev1alpha1.ComputeCell) (*metav1.Condition, error) {
	if cc.Spec.Lifecycle != computev1alpha1.CellRetired {
		return nil, nil
	}
	c := &metav1.Condition{Type: computev1alpha1.ConditionRetired, ObservedGeneration: cc.Generation}
	holder, err := r.workloadOn(ctx, cc.Spec.Pool)
	if err != nil {
		return nil, err
	}
	if holder != "" {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, computev1alpha1.ReasonNotEmpty, fmt.Sprintf("%s is still on pool %s", holder, cc.Spec.Pool)
		return c, nil
	}
	c.Status, c.Reason, c.Message = metav1.ConditionTrue, computev1alpha1.ReasonEmpty, fmt.Sprintf("nothing is on pool %s", cc.Spec.Pool)
	return c, nil
}

// workloadOn names the first instance or grant on pool, "" if none is.
// Every one is listed (retirement is rare): the pool label may disagree
// with spec.poolRef.
func (r *Reconciler) workloadOn(ctx context.Context, pool string) (string, error) {
	on := func(o metav1.Object, ref *runtimev1alpha1.LocalObjectReference) bool {
		return o.GetLabels()[runtimev1alpha1.LabelPool] == pool || (ref != nil && ref.Name == pool)
	}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, instances); err != nil {
		return "", fmt.Errorf("listing instances: %w", err)
	}
	for _, i := range instances.Items {
		if on(&i, i.Spec.PoolRef) {
			return "MachineInstance " + i.Namespace + "/" + i.Name, nil
		}
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.APIReader.List(ctx, nets); err != nil {
		return "", fmt.Errorf("listing network attachments: %w", err)
	}
	for _, g := range nets.Items {
		if on(&g, g.Spec.PoolRef) {
			return "NetworkAttachment " + g.Namespace + "/" + g.Name, nil
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.APIReader.List(ctx, vols); err != nil {
		return "", fmt.Errorf("listing volume attachments: %w", err)
	}
	for _, g := range vols.Items {
		if on(&g, g.Spec.PoolRef) {
			return "VolumeAttachment " + g.Namespace + "/" + g.Name, nil
		}
	}
	return "", nil
}

// finalize handles a cell being deleted: once it is Retired and empty
// (checked again, past the cache), its Kubernetes objects are removed and
// its finalizer released; until then the finalizer stays, and Retired
// tells why. A workload's deletion enqueues the cell again.
func (r *Reconciler) finalize(ctx context.Context, cc *computev1alpha1.ComputeCell) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(cc, computev1alpha1.FinalizerCellProtection) {
		return ctrl.Result{}, nil
	}
	retired, err := r.retired(ctx, cc)
	if err != nil {
		return ctrl.Result{}, err
	}
	if retired == nil || retired.Status != metav1.ConditionTrue {
		return ctrl.Result{}, r.writeConditions(ctx, cc, conditionsOf(retired), retiredUnlessSet(retired))
	}
	if err := remove(ctx, r.Client, cc.Name); err != nil {
		return ctrl.Result{}, err
	}
	if err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, cc, computev1alpha1.FinalizerCellProtection); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.leases.Forget(types.NamespacedName{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)})
	r.reports.Forget(cc.Name)
	return ctrl.Result{}, nil
}

// conditionsOf is c as a list to set: none when c is nil.
func conditionsOf(c *metav1.Condition) []metav1.Condition {
	if c == nil {
		return nil
	}
	return []metav1.Condition{*c}
}

// retiredUnlessSet is the Retired condition type to remove when c, the
// Retired condition, is nil: a cell that is not Retired carries none.
func retiredUnlessSet(c *metav1.Condition) []string {
	if c != nil {
		return nil
	}
	return []string{computev1alpha1.ConditionRetired}
}

// cellsOfWorkload maps an instance or grant to the cells whose pool its
// pool label names.
func (r *Reconciler) cellsOfWorkload(ctx context.Context, obj client.Object) []reconcile.Request {
	pool := obj.GetLabels()[runtimev1alpha1.LabelPool]
	var ref *runtimev1alpha1.LocalObjectReference
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		ref = o.Spec.PoolRef
	case *runtimev1alpha1.NetworkAttachment:
		ref = o.Spec.PoolRef
	case *runtimev1alpha1.VolumeAttachment:
		ref = o.Spec.PoolRef
	}
	if pool == "" && ref == nil {
		return nil
	}
	cells := &computev1alpha1.ComputeCellList{}
	if err := r.List(ctx, cells); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for _, c := range cells.Items {
		if c.Spec.Lifecycle == computev1alpha1.CellRetired && (c.Spec.Pool == pool || (ref != nil && c.Spec.Pool == ref.Name)) {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: c.Name}})
		}
	}
	return reqs
}
