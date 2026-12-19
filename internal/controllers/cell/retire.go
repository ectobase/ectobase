// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// workloadLister names the first instance or grant on pool ("" if none),
// by its pool label or its spec.poolRef (which the label may disagree
// with).
type workloadLister func(ctx context.Context, pool string) (string, error)

// retired is the cell's Retired condition (spec §3.6), only for a cell
// whose lifecycle is Retired (nil otherwise: the condition is removed).
// It is True (Empty) when no MachineInstance, NetworkAttachment or
// VolumeAttachment is on the cell's pool (by list), and when the cell is
// bound to no pool (pool nil, or the binding disagrees: nothing of a pool
// is the cell's then, and its principal is denied anyway).
func (r *Reconciler) retired(ctx context.Context, cc *computev1alpha1.ComputeCell, pool *computev1alpha1.MachinePool, list workloadLister) (*metav1.Condition, error) {
	if cc.Spec.Lifecycle != computev1alpha1.CellRetired {
		return nil, nil
	}
	c := &metav1.Condition{Type: computev1alpha1.ConditionRetired, ObservedGeneration: cc.Generation}
	if !computev1alpha1.BindingAgrees(cc, pool) {
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, computev1alpha1.ReasonEmpty, fmt.Sprintf("the cell is bound to no pool (%s does not name it back)", cc.Spec.Pool)
		return c, nil
	}
	holder, err := list(ctx, cc.Spec.Pool)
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

// poolIndex indexes instances and grants in the manager's cache by the
// pools they are on: their pool label and their spec.poolRef.
const poolIndex = "cell.pool"

// poolsOf is the poolIndex of obj.
func poolsOf(obj client.Object) []string {
	var ref *runtimev1alpha1.LocalObjectReference
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		ref = o.Spec.PoolRef
	case *runtimev1alpha1.NetworkAttachment:
		ref = o.Spec.PoolRef
	case *runtimev1alpha1.VolumeAttachment:
		ref = o.Spec.PoolRef
	}
	var pools []string
	if l := obj.GetLabels()[runtimev1alpha1.LabelPool]; l != "" {
		pools = append(pools, l)
	}
	if ref != nil && ref.Name != "" && (len(pools) == 0 || pools[0] != ref.Name) {
		pools = append(pools, ref.Name)
	}
	return pools
}

// workloadKinds are the lists retirement looks through, with their names.
func workloadKinds() []struct {
	kind string
	list client.ObjectList
} {
	return []struct {
		kind string
		list client.ObjectList
	}{
		{"MachineInstance", &runtimev1alpha1.MachineInstanceList{}},
		{"NetworkAttachment", &runtimev1alpha1.NetworkAttachmentList{}},
		{"VolumeAttachment", &runtimev1alpha1.VolumeAttachmentList{}},
	}
}

// cachedWorkload is workloadLister through the manager's cache and its
// poolIndex: the conditions of a pass.
func (r *Reconciler) cachedWorkload(ctx context.Context, pool string) (string, error) {
	for _, k := range workloadKinds() {
		if err := r.List(ctx, k.list, client.MatchingFields{poolIndex: pool}); err != nil {
			return "", fmt.Errorf("listing %ss: %w", k.kind, err)
		}
		if items, _ := meta.ExtractList(k.list); len(items) > 0 {
			m, _ := meta.Accessor(items[0])
			return k.kind + " " + m.GetNamespace() + "/" + m.GetName(), nil
		}
	}
	return "", nil
}

// uncachedWorkload is workloadLister past the cache (every object listed:
// retirement is rare): the release of the finalizer, which releases the
// cell's principal, must not trust a cache that lags a placement.
func (r *Reconciler) uncachedWorkload(ctx context.Context, pool string) (string, error) {
	for _, k := range workloadKinds() {
		if err := r.APIReader.List(ctx, k.list); err != nil {
			return "", fmt.Errorf("listing %ss: %w", k.kind, err)
		}
		items, _ := meta.ExtractList(k.list)
		for _, it := range items {
			m, _ := meta.Accessor(it)
			if slices.Contains(poolsOf(it.(client.Object)), pool) {
				return k.kind + " " + m.GetNamespace() + "/" + m.GetName(), nil
			}
		}
	}
	return "", nil
}

// finalize releases a cell being deleted once it is Retired and empty,
// checked again past the cache: its Kubernetes objects are removed and its
// finalizer dropped (done). Until then it is not done: the cell is
// reconciled as any other, and its Retired condition tells why it waits.
// A workload's deletion enqueues the cell again.
func (r *Reconciler) finalize(ctx context.Context, cc *computev1alpha1.ComputeCell, pool *computev1alpha1.MachinePool) (bool, error) {
	retired, err := r.retired(ctx, cc, pool, r.uncachedWorkload)
	if err != nil || retired == nil || retired.Status != metav1.ConditionTrue {
		return false, err
	}
	if err := remove(ctx, r.Client, cc); err != nil {
		return false, err
	}
	if err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, cc, computev1alpha1.FinalizerCellProtection); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	r.leases.Forget(types.NamespacedName{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)})
	r.reports.Forget(cc.Name)
	return true, nil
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
