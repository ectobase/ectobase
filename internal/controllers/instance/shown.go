// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"strconv"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// shows reports whether live, an instance or a grant, has all that want, the
// apply configuration this controller expands for it, would write, so that the
// apply is not needed. Its cell is the scheduler's. A field of the spec that
// want lacks counts as a difference: it is one that want takes away, or one
// that somebody else set, and then the apiserver decides.
func shows(live client.Object, want any) bool {
	switch live := live.(type) {
	case *runtimev1alpha1.MachineInstance:
		w := &runtimev1alpha1.MachineInstance{}
		if applyutil.Convert(want, w) != nil {
			return false
		}
		w.Spec.CellRef = live.Spec.CellRef
		return showsMeta(live, w) && apiequality.Semantic.DeepEqual(live.Spec, w.Spec)
	case *runtimev1alpha1.NetworkAttachment:
		w := &runtimev1alpha1.NetworkAttachment{}
		if applyutil.Convert(want, w) != nil {
			return false
		}
		w.Spec.CellRef = live.Spec.CellRef
		return showsMeta(live, w) && apiequality.Semantic.DeepEqual(live.Spec, w.Spec)
	case *runtimev1alpha1.VolumeAttachment:
		w := &runtimev1alpha1.VolumeAttachment{}
		if applyutil.Convert(want, w) != nil {
			return false
		}
		w.Spec.CellRef = live.Spec.CellRef
		return showsMeta(live, w) && apiequality.Semantic.DeepEqual(live.Spec, w.Spec)
	}
	return false
}

// showsMeta reports whether live has the labels, finalizers and owners of want, and its
// UID if want names one. Others may have added to them.
func showsMeta(live, want client.Object) bool {
	if uid := want.GetUID(); uid != "" && uid != live.GetUID() {
		return false
	}
	for k, v := range want.GetLabels() {
		if got, ok := live.GetLabels()[k]; !ok || got != v {
			return false
		}
	}
	owners := map[types.UID]metav1.OwnerReference{}
	for _, o := range live.GetOwnerReferences() {
		owners[o.UID] = o
	}
	for _, o := range want.GetOwnerReferences() {
		if got, ok := owners[o.UID]; !ok || !apiequality.Semantic.DeepEqual(got, o) {
			return false
		}
	}
	return sets.New(live.GetFinalizers()...).HasAll(want.GetFinalizers()...)
}

// shown returns what m's volumes are granted at epoch if the cache shows the
// instance and every grant of it as expand would leave them, and nothing else
// at that epoch, so that a pass has nothing to write there. Then it has nothing
// to ask the apiserver either: what expand reads past the cache keeps its writes
// from being made on a stale read. What the cache does not show yet sends an
// event, and the pass of that one looks again. ok is false in every other case.
func (r *Reconciler) shown(ctx context.Context, m *computev1alpha1.Machine, epoch int64, existing *runtimev1alpha1.MachineInstance, opts InstanceOptions) (out machineVolumes, ok bool, err error) {
	if existing.Spec.Class.Name == "" || !shows(existing,
		ExpandInstanceWith(m, epoch, existing.Spec.Class, opts).WithFinalizers(runtimev1alpha1.FinalizerGrants)) {
		return out, false, nil
	}
	list, err := listGrants(ctx, r.Client, m.Namespace,
		client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID), runtimev1alpha1.LabelEpoch: strconv.FormatInt(epoch, 10)})
	if err != nil {
		return out, false, err
	}
	grants := map[string]client.Object{}
	var nets []runtimev1alpha1.NetworkAttachment
	for _, g := range list {
		if !g.GetDeletionTimestamp().IsZero() {
			return out, false, nil
		}
		grants[g.GetName()] = g
		if na, isNet := g.(*runtimev1alpha1.NetworkAttachment); isNet {
			nets = append(nets, *na)
		}
	}
	networks, missing := ResolveNetworks(m, epoch, nets, nil)
	if len(missing) > 0 {
		return out, false, nil
	}
	out.grants = map[string]VolumeGrant{}
	for _, mv := range m.Spec.Volumes {
		if mv.VolumeRef == nil {
			continue
		}
		va, isVol := grants[GrantName(m, epoch, mv.Name)].(*runtimev1alpha1.VolumeAttachment)
		if !isVol {
			return out, false, nil
		}
		vol := &storagev1alpha1.Volume{}
		if found, err := r.lookup(ctx, vol, client.ObjectKey{Namespace: m.Namespace, Name: mv.VolumeRef.Name}); err != nil || !found {
			return out, false, err
		}
		g := VolumeGrant{UID: va.UID, Epoch: va.Spec.Epoch, VolumeUID: vol.UID, Pool: PlacedPool(vol)}
		if ref := va.Spec.StorageProviderRef; ref != nil {
			g.Pool, g.PoolUID = ref.Name, ref.UID
		} else if g.Pool != "" {
			return out, false, nil // it is to get its provider
		}
		out.grants[mv.Name] = g
	}
	wantNets, wantVols := ExpandGrantsWith(m, epoch, existing.UID, out.grants, networks, runtimev1alpha1.GrantModeActive)
	if len(wantNets)+len(wantVols) != len(list) {
		return out, false, nil // one is to be pruned
	}
	for _, na := range wantNets {
		if g := grants[*na.Name]; g == nil || !shows(g, na) {
			return out, false, nil
		}
	}
	for _, va := range wantVols {
		if g := grants[*va.Name]; g == nil || !shows(g, va) {
			return out, false, nil
		}
	}
	return out, true, nil
}
