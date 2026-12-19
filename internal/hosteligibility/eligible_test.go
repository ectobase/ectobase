// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hosteligibility_test

import (
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

func TestEligible(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	cfg := runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour}}
	lease := &coordinationv1.Lease{}
	live := func(*coordinationv1.Lease) bool { return true }
	dead := func(*coordinationv1.Lease) bool { return false }
	ready := func(h *runtimev1alpha1.Host, s metav1.ConditionStatus) *runtimev1alpha1.Host {
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: s, Reason: "x"})
		return h
	}
	for _, tc := range []struct {
		name  string
		host  *runtimev1alpha1.Host
		lease *coordinationv1.Lease
		live  func(*coordinationv1.Lease) bool
		want  bool
	}{
		{"live and ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, live, true},
		{"no lease", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), nil, live, false},
		{"expired lease, stale Ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, dead, false},
		{"not ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionFalse), lease, live, false},
		{"no Ready condition", &runtimev1alpha1.Host{}, lease, live, false},
		{"draining", ready(&runtimev1alpha1.Host{Spec: runtimev1alpha1.HostSpec{Drain: true}}, metav1.ConditionTrue), lease, live, false},
		{"lost", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "x"})
			return h
		}(), lease, live, false},
		{"quarantined", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			h.Status.LostAt = &metav1.Time{Time: now.Add(-time.Hour)}
			return h
		}(), lease, live, false},
		{"quarantine over", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			h.Status.LostAt = &metav1.Time{Time: now.Add(-4 * time.Hour)}
			return h
		}(), lease, live, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hosteligibility.Eligible(tc.host, tc.lease, tc.live, now, cfg); got != tc.want {
				t.Fatalf("got %v", got)
			}
		})
	}
}

// TestQuarantined: a host is in quarantine from lostAt for the configured
// quarantine, and NextQuarantineEnd tells when the first leaves it.
func TestQuarantined(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	cfg := runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour}}
	lostAt := func(d time.Duration) runtimev1alpha1.Host {
		return runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{LostAt: &metav1.Time{Time: now.Add(-d)}}}
	}
	hosts := []runtimev1alpha1.Host{lostAt(time.Hour), lostAt(2 * time.Hour), lostAt(4 * time.Hour), {}}
	for i, want := range []bool{true, true, false, false} {
		if got := hosteligibility.Quarantined(&hosts[i], now, cfg); got != want {
			t.Errorf("host %d: quarantined %v, want %v", i, got, want)
		}
	}
	if got := hosteligibility.NextQuarantineEnd(hosts, now, cfg); got != time.Hour {
		t.Fatalf("NextQuarantineEnd = %v, want the hour the second host has left", got)
	}
	if got := hosteligibility.NextQuarantineEnd(hosts[2:], now, cfg); got != 0 {
		t.Fatalf("NextQuarantineEnd with none in quarantine = %v", got)
	}
}
