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
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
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
