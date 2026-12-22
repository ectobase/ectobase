// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// ProviderNeeds are the central providers a placement needs (design §4.26
// item 4): the storage provider of each volume grant copy that names one
// (spec.storageProviderRef) and the plugin of each network grant copy.
func ProviderNeeds(nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) []hosteligibility.ProviderNeed {
	var needs []hosteligibility.ProviderNeed
	seen := map[string]bool{}
	add := func(n hosteligibility.ProviderNeed) {
		if k := string(n.Kind) + "/" + n.Name + "/" + string(n.UID); !seen[k] {
			seen[k] = true
			needs = append(needs, n)
		}
	}
	for _, va := range vols {
		if ref := va.Spec.StorageProviderRef; ref != nil {
			add(hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderVolumePool, Name: ref.Name, UID: ref.UID})
		}
	}
	for _, na := range nets {
		if ref := na.Spec.PluginRef; ref != nil {
			add(hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: ref.Name, UID: ref.UID})
		}
	}
	return needs
}

// Required reports whether need's provider requires readiness in this cell:
// some report of it carries spec.readinessRequired, which central copies
// from the provider's registration (HostReadiness Required). It is never
// derived from the provider's answers, so a provider that stops answering
// stays required (design §4.26, the three PoC states).
func Required(need hosteligibility.ProviderNeed, reports []runtimev1alpha1.HostProviderStatus) bool {
	for i := range reports {
		p := reports[i].Spec.ProviderRef
		if p.Kind == need.Kind && p.Name == need.Name && (need.UID == "" || p.UID == need.UID) && reports[i].Spec.ReadinessRequired {
			return true
		}
	}
	return false
}

// ProviderFit keeps the hosts on which every provider the placement needs
// is eligible (design §4.26; the PoC's three states): a provider that does
// not require readiness takes no part (state 1, placement as before); one
// that does is eligible on a host only with a current, Ready and, per its
// declared exclusion guarantee, healthy report of that host's incarnation
// (state 2); a report missing, stale or unhealthy makes the host a misfit
// naming the provider and the reason (state 3).
func ProviderFit(hosts []HostInfo, needs []hosteligibility.ProviderNeed, reports []runtimev1alpha1.HostProviderStatus) ([]HostInfo, []HostMisfit) {
	var required []hosteligibility.ProviderNeed
	for _, n := range needs {
		if Required(n, reports) {
			required = append(required, n)
		}
	}
	if len(required) == 0 {
		return hosts, nil
	}
	fit := make([]HostInfo, 0, len(hosts))
	var misfits []HostMisfit
	for _, h := range hosts {
		mine := map[string]*runtimev1alpha1.HostProviderStatus{}
		for i := range reports {
			if reports[i].Spec.HostRef.UID == h.UID {
				mine[reports[i].Name] = &reports[i]
			}
		}
		host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.Name, UID: h.UID}}
		if m := hosteligibility.ProvidersEligible(host, required, mine); m != nil {
			misfits = append(misfits, HostMisfit{Host: h.Name, Reason: fmt.Sprintf("provider %s: %s (%s)", m.Need, m.Reason, m.Message)})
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
