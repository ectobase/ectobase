// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hosteligibility_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

func providerReport(host types.UID, kind runtimev1alpha1.ProviderKind, name string, uid types.UID, g runtimev1alpha1.ExclusionGuarantee, conds ...metav1.Condition) *runtimev1alpha1.HostProviderStatus {
	r := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, kind, uid), Generation: 2},
		Spec: runtimev1alpha1.HostProviderStatusSpec{
			HostRef:     runtimev1alpha1.HostReference{Name: "h1", UID: host, Generation: "x"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: kind, Name: name, UID: uid},
		},
		Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: host, ObservedGeneration: 2, ExclusionGuarantee: g, Conditions: conds},
	}
	return r
}

func cond(t string, s metav1.ConditionStatus, reason string) metav1.Condition {
	return metav1.Condition{Type: t, Status: s, Reason: reason}
}

// TestProvidersEligible (user decision 2026-12-20; design §4.26 items 1,
// 2; FI1; plan B PR.5 and the B7.5 tests): Eligible = CurrentReport AND
// Ready AND (FenceIntegrityNotApplicable OR FenceIntegrityHealthy) AND
// WorkloadRequirementsSatisfied, each need on its own, fail-closed.
func TestProvidersEligible(t *testing.T) {
	host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h1", UID: "hu1"}}
	ready := cond(runtimev1alpha1.ConditionProviderReady, metav1.ConditionTrue, "Ready")
	healthy := cond(runtimev1alpha1.ConditionFenceIntegrityHealthy, metav1.ConditionTrue, "Healthy")
	runtimeNeed := hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderMachineRuntime, Name: "machineruntime", UID: "hu1"}
	cephNeed := hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: "pool-a"}
	netNeed := hosteligibility.ProviderNeed{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: "evpn", UID: "plugin-1"}

	for _, tc := range []struct {
		name    string
		needs   []hosteligibility.ProviderNeed
		reports []*runtimev1alpha1.HostProviderStatus
		want    string // "" eligible, else the misfit reason
	}{
		{"a runtime without fencing capability: eligible with a current Ready", []hosteligibility.ProviderNeed{runtimeNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderMachineRuntime, "machineruntime", "hu1", runtimev1alpha1.ExclusionNotProvided, ready)}, ""},
		{"a fencing provider Ready and healthy", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", runtimev1alpha1.ExclusionProvided, ready, healthy)}, ""},
		{"a fencing-capable provider that omits its integrity: ineligible", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", runtimev1alpha1.ExclusionProvided, ready)}, hosteligibility.ReasonIntegrity},
		{"its integrity False", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", runtimev1alpha1.ExclusionProvided, ready,
				cond(runtimev1alpha1.ConditionFenceIntegrityHealthy, metav1.ConditionFalse, runtimev1alpha1.ReasonFenceIncident))}, hosteligibility.ReasonIntegrity},
		{"no declaration: fails closed", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", "", ready, healthy)}, hosteligibility.ReasonUndeclared},
		{"Ready False", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", runtimev1alpha1.ExclusionProvided,
				cond(runtimev1alpha1.ConditionProviderReady, metav1.ConditionFalse, runtimev1alpha1.ReasonOutstandingHostFence), healthy)}, hosteligibility.ReasonProviderNotReady},
		{"a reflection lost", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", runtimev1alpha1.ExclusionProvided,
				cond(runtimev1alpha1.ConditionProviderReady, metav1.ConditionUnknown, runtimev1alpha1.ReasonReflectionLost), healthy)}, hosteligibility.ReasonProviderNotReady},
		{"no report", []hosteligibility.ProviderNeed{cephNeed}, nil, hosteligibility.ReasonNoReport},
		{"only a report of the provider's predecessor (recreated under its name)", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a-before", runtimev1alpha1.ExclusionProvided, ready, healthy)}, hosteligibility.ReasonNoReport},
		{"a report of an earlier incarnation of the host", []hosteligibility.ProviderNeed{runtimeNeed},
			[]*runtimev1alpha1.HostProviderStatus{func() *runtimev1alpha1.HostProviderStatus {
				r := providerReport("hu1", runtimev1alpha1.ProviderMachineRuntime, "machineruntime", "hu1", runtimev1alpha1.ExclusionNotProvided, ready)
				r.Status.ObservedHostUID = "hu0"
				return r
			}()}, hosteligibility.ReasonStaleReport},
		{"a generation the provider has not assessed", []hosteligibility.ProviderNeed{cephNeed},
			[]*runtimev1alpha1.HostProviderStatus{func() *runtimev1alpha1.HostProviderStatus {
				r := providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", runtimev1alpha1.ExclusionProvided, ready, healthy)
				r.Generation = 3
				return r
			}()}, hosteligibility.ReasonStaleReport},
		{"a workload needing an exclusion guarantee on a provider without one", []hosteligibility.ProviderNeed{{Kind: runtimev1alpha1.ProviderMachineRuntime, Name: "machineruntime", UID: "hu1", RequireExclusion: true}},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderMachineRuntime, "machineruntime", "hu1", runtimev1alpha1.ExclusionNotProvided, ready)}, hosteligibility.ReasonNoExclusion},
		{"a network plugin, whatever the report of its earlier registration says", []hosteligibility.ProviderNeed{netNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderNetworkPlugin, "evpn", "plugin-1", runtimev1alpha1.ExclusionProvided, ready, healthy),
				providerReport("hu1", runtimev1alpha1.ProviderNetworkPlugin, "evpn", "plugin-0", runtimev1alpha1.ExclusionProvided, ready)}, ""},
		{"a network plugin with only a report of its earlier registration", []hosteligibility.ProviderNeed{netNeed},
			[]*runtimev1alpha1.HostProviderStatus{providerReport("hu1", runtimev1alpha1.ProviderNetworkPlugin, "evpn", "plugin-0", runtimev1alpha1.ExclusionProvided, ready, healthy)}, hosteligibility.ReasonNoReport},
		{"an unrelated provider unhealthy: eligible", []hosteligibility.ProviderNeed{runtimeNeed},
			[]*runtimev1alpha1.HostProviderStatus{
				providerReport("hu1", runtimev1alpha1.ProviderMachineRuntime, "machineruntime", "hu1", runtimev1alpha1.ExclusionNotProvided, ready),
				providerReport("hu1", runtimev1alpha1.ProviderVolumePool, "ceph-b", "pool-b", runtimev1alpha1.ExclusionProvided, ready),
			}, ""},
	} {
		reports := map[string]*runtimev1alpha1.HostProviderStatus{}
		for _, r := range tc.reports {
			reports[r.Name] = r
		}
		got := hosteligibility.ProvidersEligible("cell-uid", host, tc.needs, reports)
		switch {
		case tc.want == "" && got != nil:
			t.Errorf("%s: ineligible: %v", tc.name, got)
		case tc.want != "" && (got == nil || got.Reason != tc.want):
			t.Errorf("%s: %v, want %s", tc.name, got, tc.want)
		}
	}
}

// TestServes: a provider serves a cell if it is eligible on one of the hosts that count.
func TestServes(t *testing.T) {
	const pool = runtimev1alpha1.ProviderVolumePool
	ready, healthy := cond(runtimev1alpha1.ConditionProviderReady, metav1.ConditionTrue, "Ready"), cond(runtimev1alpha1.ConditionFenceIntegrityHealthy, metav1.ConditionTrue, "NoOpenIncident")
	well := func(host types.UID, name string) runtimev1alpha1.HostProviderStatus {
		return *providerReport(host, pool, name, types.UID(name+"-uid"), runtimev1alpha1.ExclusionProvided, ready, healthy)
	}
	out := *providerReport("hu1", pool, "ceph", "ceph-uid", runtimev1alpha1.ExclusionProvided, cond(runtimev1alpha1.ConditionProviderReady, metav1.ConditionUnknown, "Down"), healthy)
	for name, tc := range map[string]struct {
		hosts   []types.UID
		reports []runtimev1alpha1.HostProviderStatus
		want    bool
	}{
		"well on one of two":           {[]types.UID{"hu1", "hu2"}, []runtimev1alpha1.HostProviderStatus{out, well("hu2", "ceph")}, true},
		"well only on one that is out": {[]types.UID{"hu1"}, []runtimev1alpha1.HostProviderStatus{out, well("hu2", "ceph")}, false},
		"another one is well":          {[]types.UID{"hu1"}, []runtimev1alpha1.HostProviderStatus{out, well("hu1", "other")}, false},
		"it reported nothing yet":      {[]types.UID{"hu1"}, nil, false},
	} {
		if got := hosteligibility.Serves(pool, "ceph", sets.New(tc.hosts...), tc.reports); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

func TestDeclares(t *testing.T) {
	const plugin = runtimev1alpha1.ProviderNetworkPlugin
	of := func(host types.UID, uid types.UID, g runtimev1alpha1.ExclusionGuarantee, ready metav1.ConditionStatus, observed int64) runtimev1alpha1.HostProviderStatus {
		r := providerReport(host, plugin, "net", uid, g, metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: ready})
		r.Generation, r.Status.ObservedGeneration = 2, observed
		return *r
	}
	const yes, no = runtimev1alpha1.ExclusionProvided, runtimev1alpha1.ExclusionNotProvided
	const here, away = metav1.ConditionTrue, metav1.ConditionUnknown
	for name, tc := range map[string]struct {
		uid             types.UID
		reports         []runtimev1alpha1.HostProviderStatus
		provided, known bool
	}{
		"nobody ever said anything":                     {"n1", nil, false, false},
		"a report that declares nothing yet":            {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", "", here, 2)}, false, false},
		"another registration's":                        {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n0", yes, here, 2)}, false, false},
		"any registration, as the grant is gone":        {"", []runtimev1alpha1.HostProviderStatus{of("h1", "n0", yes, here, 2)}, true, true},
		"it can":                                        {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", yes, here, 2)}, true, true},
		"it can, as it said before it was away":         {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", yes, away, 2)}, true, true},
		"it can, as it said of the host as it was":      {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", yes, here, 1)}, true, true},
		"it can, and is not ready":                      {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", yes, metav1.ConditionFalse, 2)}, true, true},
		"it cannot":                                     {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", no, here, 2)}, false, true},
		"it cannot, as it said before it was away":      {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", no, away, 2)}, false, true},
		"it can no more, and an old report is left":     {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", yes, away, 2), of("h2", "n1", no, here, 2)}, false, true},
		"it can by now, and an old report is left":      {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", no, away, 2), of("h2", "n1", yes, here, 2)}, true, true},
		"another provider's word is none of this one's": {"n1", []runtimev1alpha1.HostProviderStatus{of("h1", "n1", yes, here, 2), of("h1", "n2", no, here, 2)}, true, true},
	} {
		if provided, known := hosteligibility.Declares(plugin, "net", tc.uid, tc.reports); provided != tc.provided || known != tc.known {
			t.Errorf("%s: provided %v, known %v, want %v, %v", name, provided, known, tc.provided, tc.known)
		}
	}
}
