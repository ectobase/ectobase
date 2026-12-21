// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellproviders projects, onto each ComputeCell's
// status.providers, the central providers that apply to the cell (cell
// allocation and fencing design §4.26; user decision 2026-12-20): the
// broker discovers them from its own ComputeCell and reads no provider
// object, so a cell learns of no other cell's provider.
package cellproviders

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// FieldManager is the projection's field manager: ComputeCell
// status.providers, which it alone writes.
const FieldManager = "ectobase-cell-providers"

// The provider kinds of a cell (compute.CellProviderKinds).
const (
	KindVolumePool    = "VolumePool"
	KindNetworkPlugin = "NetworkPlugin"
)

// Inputs are what a cell's providers are projected from: the cell's
// MachinePool (nil if missing), every provider object, the grants assigned
// to the pool and the Fences of its instances.
type Inputs struct {
	Pool    *computev1alpha1.MachinePool
	Pools   []storagev1alpha1.VolumePool
	Plugins []networkingv1alpha1.NetworkPlugin
	Volumes []runtimev1alpha1.VolumeAttachment
	Nets    []runtimev1alpha1.NetworkAttachment
	Fences  []runtimev1alpha1.Fence
}

// Providers are the providers that apply to a cell, sorted by kind and
// name, each with its provider object's UID:
//   - every VolumePool whose reachableFrom selects the MachinePool's labels;
//   - every network plugin a profile of the MachinePool lists;
//   - the storage provider of every volume grant assigned to the pool (by
//     its spec.storageProviderRef; a grant without one needs none), and
//     the plugin of every network grant assigned to it;
//   - every enforcer of a Fence of an instance of the pool, until the Fence
//     is gone: an obligation keeps its provider discoverable, whatever the
//     provider's reachability now.
//
// A provider whose object does not exist (deleted, or not registered yet)
// is left out: it has no reports. A grant's storageProviderRef naming
// another incarnation of its pool keeps its own UID: the cell then finds
// no report of it, and its placement fails closed.
func Providers(in Inputs) []computev1alpha1.CellProvider {
	type key struct{ kind, name string }
	poolUID, required := map[string]types.UID{}, map[key]bool{}
	for _, p := range in.Pools {
		poolUID[p.Name] = p.UID
		required[key{KindVolumePool, p.Name}] = p.Spec.HostReadiness == storagev1alpha1.HostReadinessRequired
	}
	pluginUID := map[string]types.UID{}
	for _, p := range in.Plugins {
		pluginUID[p.Name] = p.UID
		required[key{KindNetworkPlugin, p.Name}] = p.Spec.HostReadiness == networkingv1alpha1.HostReadinessRequired
	}
	out := map[key]types.UID{}
	addPool := func(name string) {
		if uid, ok := poolUID[name]; ok && name != "" {
			out[key{KindVolumePool, name}] = uid
		}
	}
	addPlugin := func(name string) {
		if uid, ok := pluginUID[name]; ok && name != "" {
			out[key{KindNetworkPlugin, name}] = uid
		}
	}
	if in.Pool != nil {
		set := labels.Set(in.Pool.Labels)
		for _, p := range in.Pools {
			if sel := p.Status.ReachableFrom; sel != nil {
				if s, err := metav1.LabelSelectorAsSelector(sel); err == nil && s.Matches(set) {
					addPool(p.Name)
				}
			}
		}
		for _, profile := range in.Pool.Status.NetworkProfiles {
			for _, plugin := range profile.Plugins {
				addPlugin(plugin.Name)
			}
		}
	}
	for _, va := range in.Volumes {
		if ref := va.Spec.StorageProviderRef; ref != nil {
			out[key{KindVolumePool, ref.Name}] = ref.UID
		}
	}
	for _, na := range in.Nets {
		addPlugin(na.Spec.Plugin)
	}
	for _, f := range in.Fences {
		for _, e := range f.Spec.Enforcers {
			if pool, ok := strings.CutPrefix(e, runtimev1alpha1.VolumePoolEnforcerPrefix); ok {
				addPool(pool)
			} else {
				addPlugin(e)
			}
		}
	}
	providers := make([]computev1alpha1.CellProvider, 0, len(out))
	for k, uid := range out {
		providers = append(providers, computev1alpha1.CellProvider{Kind: k.kind, Name: k.name, UID: uid, ReadinessRequired: required[k]})
	}
	slices.SortFunc(providers, func(a, b computev1alpha1.CellProvider) int {
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return providers
}

// Reconciler keeps each ComputeCell's status.providers.
type Reconciler struct {
	client.Client
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cc := &computev1alpha1.ComputeCell{}
	if err := r.Get(ctx, req.NamespacedName, cc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	in := Inputs{}
	pool := &computev1alpha1.MachinePool{}
	if err := r.Get(ctx, client.ObjectKey{Name: cc.Spec.Pool}, pool); client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	} else if err == nil {
		in.Pool = pool
	}
	pools := &storagev1alpha1.VolumePoolList{}
	plugins := &networkingv1alpha1.NetworkPluginList{}
	vas := &runtimev1alpha1.VolumeAttachmentList{}
	nas := &runtimev1alpha1.NetworkAttachmentList{}
	fences := &runtimev1alpha1.FenceList{}
	for _, l := range []client.ObjectList{pools, plugins, vas, nas} {
		if err := r.List(ctx, l); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.List(ctx, fences, client.HasLabels{runtimev1alpha1.FencePoolLabel(cc.Spec.Pool)}); err != nil {
		return ctrl.Result{}, err
	}
	in.Pools, in.Plugins, in.Fences = pools.Items, plugins.Items, fences.Items
	onPool := func(ref *runtimev1alpha1.LocalObjectReference) bool { return ref != nil && ref.Name == cc.Spec.Pool }
	for _, va := range vas.Items {
		if onPool(va.Spec.PoolRef) {
			in.Volumes = append(in.Volumes, va)
		}
	}
	for _, na := range nas.Items {
		if onPool(na.Spec.PoolRef) {
			in.Nets = append(in.Nets, na)
		}
	}
	want := Providers(in)
	if equality.Semantic.DeepEqual(cc.Status.Providers, want) || (len(want) == 0 && len(cc.Status.Providers) == 0) {
		return ctrl.Result{}, nil
	}
	status := computeac.ComputeCellStatus()
	for _, p := range want {
		status.WithProviders(computeac.CellProvider().WithKind(p.Kind).WithName(p.Name).WithUID(p.UID).WithReadinessRequired(p.ReadinessRequired))
	}
	obj := computeac.ComputeCell(cc.Name).WithUID(cc.UID).WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ctrl.Result{}, fmt.Errorf("projecting the providers of cell %s: %w", cc.Name, err)
	}
	return ctrl.Result{}, nil
}

// SetupWithManager registers the reconciler: a change of any input
// projects every cell again (cells are few).
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	all := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		cells := &computev1alpha1.ComputeCellList{}
		if err := r.List(ctx, cells); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(cells.Items))
		for _, c := range cells.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: c.Name}})
		}
		return reqs
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("cell-providers").
		For(&computev1alpha1.ComputeCell{}).
		Watches(&computev1alpha1.MachinePool{}, all).
		Watches(&storagev1alpha1.VolumePool{}, all).
		Watches(&networkingv1alpha1.NetworkPlugin{}, all).
		Watches(&runtimev1alpha1.VolumeAttachment{}, all).
		Watches(&runtimev1alpha1.NetworkAttachment{}, all).
		Watches(&runtimev1alpha1.Fence{}, all).
		Complete(r)
}
