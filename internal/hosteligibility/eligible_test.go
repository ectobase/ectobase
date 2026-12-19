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

// TestQuarantineNeverShortens: a host's quarantine lasts until the later of
// the end the hostwatch stamped when it declared the host lost
// (status.quarantineUntil, under the quarantine then in force) and lostAt
// plus the quarantine now in force. A cell admin shortening the quarantine
// never shortens the protection of a host already in it (cell-controllers
// spec §6.3: timing changes never shorten outstanding protection), while
// lengthening it extends that protection.
func TestQuarantineNeverShortens(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	quarantine := func(d time.Duration) runtimev1alpha1.CellConfigurationSpec {
		return runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: d}}
	}
	// Declared lost an hour ago under a 3h quarantine: stamped until 2h from now.
	stamped := runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
		LostAt:          &metav1.Time{Time: now.Add(-time.Hour)},
		QuarantineUntil: &metav1.Time{Time: now.Add(2 * time.Hour)},
	}}
	for _, tc := range []struct {
		name       string
		at         time.Duration
		quarantine time.Duration
		want       bool
		next       time.Duration
	}{
		{"as stamped", 0, 3 * time.Hour, true, 2 * time.Hour},
		{"shortened to 30m: the stamp still holds", 0, 30 * time.Minute, true, 2 * time.Hour},
		{"shortened to nothing: the stamp still holds", 0, time.Nanosecond, true, 2 * time.Hour},
		{"shortened, once the stamp passed", 2 * time.Hour, 30 * time.Minute, false, 0},
		{"lengthened to 5h: lostAt plus 5h", 0, 5 * time.Hour, true, 4 * time.Hour},
		{"lengthened, past the stamp", 3 * time.Hour, 5 * time.Hour, true, time.Hour},
		{"lengthened, past both", 4 * time.Hour, 5 * time.Hour, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := now.Add(tc.at)
			if got := hosteligibility.Quarantined(&stamped, at, quarantine(tc.quarantine)); got != tc.want {
				t.Fatalf("quarantined %v, want %v", got, tc.want)
			}
			if got := hosteligibility.NextQuarantineEnd([]runtimev1alpha1.Host{stamped}, at, quarantine(tc.quarantine)); got != tc.next {
				t.Fatalf("NextQuarantineEnd = %v, want %v", got, tc.next)
			}
			ready := stamped.DeepCopy()
			meta.SetStatusCondition(&ready.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "x"})
			live := func(*coordinationv1.Lease) bool { return true }
			if got := hosteligibility.Eligible(ready, &coordinationv1.Lease{}, live, at, quarantine(tc.quarantine)); got == tc.want {
				t.Fatalf("eligible %v while quarantined %v", got, tc.want)
			}
		})
	}
}
