// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// ProviderNeeds are the providers a placement on the Host incarnation host
// needs (design §4.26 item 4): the host's machine runtime, then the storage
// provider of each volume grant copy (spec.storageProviderRef) and the
// plugin registration of each network grant copy, sorted, so that the first
// misfit, which HostScheduled names, is the same in every pass. A volume
// grant without a storage provider, whose VolumePool is not registered, is
// a need no host meets: it names the pool by the grant's label, or else the
// Volume. A network grant without a plugin never gets here: it fits no host
// (netclass.Fit).
func ProviderNeeds(host types.UID, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) []hosteligibility.ProviderNeed {
	var grants []hosteligibility.ProviderNeed
	for _, va := range vols {
		need := hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderVolumePool}
		if ref := va.Spec.StorageProviderRef; ref != nil {
			need.Name, need.UID = ref.Name, ref.UID
		} else if need.Name = va.Labels[storagev1alpha1.LabelVolumePool]; need.Name == "" {
			need.Name = "of volume " + va.Spec.VolumeRef.Name
		}
		grants = append(grants, need)
	}
	for _, na := range nets {
		if ref := na.Spec.PluginRef; ref != nil {
			grants = append(grants, hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: ref.Name, UID: ref.UID})
		}
	}
	key := func(n hosteligibility.ProviderNeed) string { return n.String() + " " + string(n.UID) }
	slices.SortFunc(grants, func(a, b hosteligibility.ProviderNeed) int { return strings.Compare(key(a), key(b)) })
	runtime := hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderMachineRuntime, Name: runtimev1alpha1.MachineRuntimeProvider, UID: host}
	return append([]hosteligibility.ProviderNeed{runtime}, slices.Compact(grants)...)
}

// ProviderFit keeps the hosts on which every provider the placement needs
// (ProviderNeeds) is eligible: each has a current, Ready and, per its
// declared exclusion guarantee, healthy report of the host's incarnation
// (hosteligibility.ProvidersEligible), named after cell, the UID of
// the instance's ComputeCell. A report missing, stale or unhealthy
// makes the host a misfit naming the provider and the reason; so does a
// Host that is not Ready, whatever its machine runtime's report says yet.
func ProviderFit(cell types.UID, hosts []HostInfo, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment,
	reports []runtimev1alpha1.HostProviderStatus) ([]HostInfo, []HostMisfit) {
	byName := make(map[string]*runtimev1alpha1.HostProviderStatus, len(reports))
	for i := range reports {
		byName[reports[i].Name] = &reports[i]
	}
	var fit []HostInfo
	var misfits []HostMisfit
	for _, h := range hosts {
		host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.Name, UID: h.UID}}
		if m := hosteligibility.ProvidersEligible(cell, host, ProviderNeeds(h.UID, nets, vols), byName); m != nil {
			misfits = append(misfits, HostMisfit{Host: h.Name, Reason: fmt.Sprintf("provider %s: %s (%s)", m.Need, m.Reason, m.Message)})
			continue
		}
		if h.NotReady {
			misfits = append(misfits, HostMisfit{Host: h.Name, Reason: fmt.Sprintf("provider %s: the host is not Ready", ProviderNeeds(h.UID, nil, nil)[0])})
			continue
		}
		fit = append(fit, h)
	}
	return fit, misfits
}

// providerReports reads the cell's provider reports past the cache: the
// providers' state as stored now decides each placement.
func (r *Reconciler) providerReports(ctx context.Context) ([]runtimev1alpha1.HostProviderStatus, error) {
	list := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.reader().List(ctx, list); err != nil {
		return nil, fmt.Errorf("reading the provider reports: %w", err)
	}
	return list.Items, nil
}
