// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"slices"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/liveness"
)

func TestServingProviders(t *testing.T) {
	start := time.Unix(1000, 0)
	lease := func(name, holder string, renewed time.Time) coordinationv1.Lease {
		l := coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name, UID: "u"},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: ptr.To[int32](15), RenewTime: &metav1.MicroTime{Time: renewed}}}
		if holder == "" {
			l.Spec.HolderIdentity = nil
		}
		return l
	}
	obs := &liveness.Observer{}
	at := func(seconds int, leases ...coordinationv1.Lease) HealthReport {
		rep := HealthReport{}
		rep.Serving, rep.Unobserved = ServingProviders(leases, obs, start.Add(time.Duration(seconds)*time.Second), start)
		return rep
	}
	is := func(what string, rep HealthReport, stored []any, want ...string) {
		t.Helper()
		u := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{}}}
		if stored != nil {
			u.Object["status"].(map[string]any)["servingProviders"] = stored
		}
		if err := setServing(u, rep); err != nil {
			t.Fatal(err)
		}
		var got []string
		list, _, _ := unstructured.NestedSlice(u.Object, "status", "servingProviders")
		for _, p := range list {
			got = append(got, p.(map[string]any)["kind"].(string)+"/"+p.(map[string]any)["name"].(string))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: %q serve, want %q", what, got, want)
		}
	}
	ssd := runtimev1alpha1.VolumeProviderLeaseName("ssd")
	evpn := runtimev1alpha1.ProviderLeaseName("evpn")
	others := []coordinationv1.Lease{lease(policy.LeaseScheduler, "s", start), lease("volumeprovider-ssd.storage.ectobase.dev", "v", start)}
	before := []any{map[string]any{"kind": "VolumePool", "name": "ssd"}, map[string]any{"kind": "VolumePool", "name": "gone"}}

	first := at(1, append(others, lease(ssd, "v", start), lease(evpn, "n", start))...)
	is("only found, never served", first, nil)
	is("only found, served by the last report", first, before, "VolumePool/ssd")
	is("renewed", at(5, lease(ssd, "v", start.Add(5*time.Second)), lease(evpn, "n", start.Add(5*time.Second))), nil, "NetworkPlugin/evpn", "VolumePool/ssd")
	is("one handed back", at(6, lease(ssd, "", start.Add(6*time.Second)), lease(evpn, "n", start.Add(5*time.Second))), before, "NetworkPlugin/evpn")
	at(16, lease(ssd, "w", start.Add(16*time.Second)))
	is("one run out, and one taken over", at(21, lease(ssd, "w", start.Add(20*time.Second)), lease(evpn, "n", start.Add(5*time.Second))), before, "VolumePool/ssd")

	a, b := HealthReport{Serving: first.Unobserved}, HealthReport{}
	if c := (Cadence{Interval: time.Minute}); !c.Due(a, b, 10*time.Second) || c.Due(a, a, 10*time.Second) {
		t.Error("a provider that stops serving is reported at once, and the same ones are not")
	}
}

// TestServesOnlyWhereItIsWell: a provider that is well on no healthy host serves nobody.
func TestServesOnlyWhereItIsWell(t *testing.T) {
	ssd, evpn := computev1alpha1.CellServingProvider{Kind: "VolumePool", Name: "ssd"}, computev1alpha1.CellServingProvider{Kind: "NetworkPlugin", Name: "evpn"}
	report := func(p computev1alpha1.CellServingProvider, host types.UID) runtimev1alpha1.HostProviderStatus {
		r := runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Generation: 1}}
		r.Spec.HostRef.UID, r.Spec.ProviderRef = host, runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderKind(p.Kind), Name: p.Name, UID: "u"}
		r.Status = runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: host, ObservedGeneration: 1, ExclusionGuarantee: runtimev1alpha1.ExclusionNotProvided,
			Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue}}}
		return r
	}
	here := []hostscheduler.HostInfo{{Name: "h1", UID: "h1"}}
	for name, tc := range map[string]struct {
		healthy             []hostscheduler.HostInfo
		reports             []runtimev1alpha1.HostProviderStatus
		observed            bool
		serving, unobserved []computev1alpha1.CellServingProvider
	}{
		"both are well":                       {here, []runtimev1alpha1.HostProviderStatus{report(ssd, "h1"), report(evpn, "h1")}, true, []computev1alpha1.CellServingProvider{evpn, ssd}, nil},
		"one is well elsewhere only":          {here, []runtimev1alpha1.HostProviderStatus{report(ssd, "h2"), report(evpn, "h1")}, true, []computev1alpha1.CellServingProvider{evpn}, nil},
		"the hosts are not all known yet":     {here, []runtimev1alpha1.HostProviderStatus{report(evpn, "h1")}, false, []computev1alpha1.CellServingProvider{evpn}, []computev1alpha1.CellServingProvider{ssd}},
		"no host is healthy, whoever is well": {nil, nil, true, []computev1alpha1.CellServingProvider{evpn, ssd}, nil},
	} {
		rep := HealthReport{Serving: []computev1alpha1.CellServingProvider{evpn, ssd}}
		if rep.notWell(tc.healthy, tc.reports, tc.observed); !slices.Equal(rep.Serving, tc.serving) || !slices.Equal(rep.Unobserved, tc.unobserved) {
			t.Errorf("%s: %v serve and %v are unobserved, want %v and %v", name, rep.Serving, rep.Unobserved, tc.serving, tc.unobserved)
		}
	}
}
