// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestProviderFitStates (design §4.26; the PoC's three states): a provider
// whose registration does not require readiness never blocks, whatever its
// reports say (state 1); one that does is eligible on a host with a
// current, Ready, healthy report (state 2), and blocks on a host whose
// report is missing, stale or unhealthy (state 3), including when its
// provider stopped answering: the requirement is the registration's, not a
// live answer, so it never falls back to state 1.
func TestProviderFitStates(t *testing.T) {
	hosts := []HostInfo{{Name: "h1", UID: "u1"}, {Name: "h2", UID: "u2"}, {Name: "h3", UID: "u3"}}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{"root": {Spec: runtimev1alpha1.VolumeAttachmentSpec{
		StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ceph-a", UID: "pool-a"}}}}
	needs := ProviderNeeds(nil, vols)
	report := func(host types.UID, required bool, conds ...metav1.Condition) runtimev1alpha1.HostProviderStatus {
		return runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(host, runtimev1alpha1.ProviderVolumePool, "pool-a"), Generation: 1},
			Spec: runtimev1alpha1.HostProviderStatusSpec{ReadinessRequired: required,
				HostRef:     runtimev1alpha1.HostReference{Name: "h", UID: host},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: "pool-a"}},
			Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: host, ObservedGeneration: 1,
				ExclusionGuarantee: runtimev1alpha1.ExclusionProvided, Conditions: conds},
		}
	}
	ready := metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue}
	healthy := metav1.Condition{Type: runtimev1alpha1.ConditionFenceIntegrityHealthy, Status: metav1.ConditionTrue}
	unreachable := metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionUnknown, Reason: runtimev1alpha1.ReasonProviderUnavailable}
	names := func(hs []HostInfo) []string {
		var out []string
		for _, h := range hs {
			out = append(out, h.Name)
		}
		return out
	}

	// State 1: not required; reports unhealthy or missing take no part.
	if fit, _ := ProviderFit(hosts, needs, []runtimev1alpha1.HostProviderStatus{report("u1", false, unreachable)}); len(fit) != 3 {
		t.Fatalf("state 1: %v", names(fit))
	}
	if fit, _ := ProviderFit(hosts, needs, nil); len(fit) != 3 {
		t.Fatalf("state 1, no report at all: %v", names(fit))
	}

	// Required: h1 current and healthy (state 2); h2 unhealthy because its
	// provider cannot be reached (state 3, never back to 1); h3 no report.
	reports := []runtimev1alpha1.HostProviderStatus{report("u1", true, ready, healthy), report("u2", true, unreachable)}
	fit, misfits := ProviderFit(hosts, needs, reports)
	if got := names(fit); !slices.Equal(got, []string{"h1"}) {
		t.Fatalf("required: fit %v, want h1", got)
	}
	if len(misfits) != 2 {
		t.Fatalf("misfits %v, want h2 and h3", misfits)
	}
	// A report the provider never assessed (no declaration) blocks too.
	stale := report("u1", true)
	stale.Status = runtimev1alpha1.HostProviderStatusStatus{}
	if fit, _ := ProviderFit(hosts[:1], needs, []runtimev1alpha1.HostProviderStatus{stale}); len(fit) != 0 {
		t.Fatalf("an unassessed required report: %v", names(fit))
	}
	// A placement needing no provider is never blocked.
	if fit, _ := ProviderFit(hosts, nil, reports); len(fit) != 3 {
		t.Fatalf("no needs: %v", names(fit))
	}
}
