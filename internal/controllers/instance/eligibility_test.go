// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/event"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// TestRefusalOrder pins the order of the DelegationReady reasons (contracts
// note, section 8): of several, the first is shown.
func TestRefusalOrder(t *testing.T) {
	order := []string{
		computev1alpha1.ReasonEpochsExhausted,
		computev1alpha1.ReasonVolumeUIDMismatch,
		computev1alpha1.ReasonNoProvider, computev1alpha1.ReasonProviderUnavailable, computev1alpha1.ReasonIntegrityIncident,
	}
	for i, want := range order {
		r := refusals{}
		for _, reason := range order[i:] {
			r.add(reason, "%s, once", reason)
			r.add(reason, "twice")
		}
		c := r.condition()
		if c == nil || c.Reason != want || c.Message != want+", once; twice" || c.Status != metav1.ConditionFalse {
			t.Errorf("from %s on: %+v", want, c)
		}
	}
	if c := (refusals{}).condition(); c != nil {
		t.Errorf("no refusal: %+v", c)
	}
}

func TestLeaseResumed(t *testing.T) {
	start := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	lease := func(namespace, holder string, renewed time.Duration) *coordinationv1.Lease {
		return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "volume-pool.p"}, Spec: coordinationv1.LeaseSpec{
			HolderIdentity: ptr.To(holder), LeaseDurationSeconds: ptr.To[int32](15), RenewTime: ptr.To(metav1.NewMicroTime(start.Add(renewed)))}}
	}
	var noted []*coordinationv1.Lease
	p := leaseResumed("ns", func(l *coordinationv1.Lease) { noted = append(noted, l) })
	for name, tc := range map[string]struct {
		is   *coordinationv1.Lease
		want bool
	}{
		"renewed in time":      {lease("ns", "a", 10*time.Second), false},
		"renewed after it ran": {lease("ns", "a", 16*time.Second), true},
		"another holder":       {lease("ns", "b", 10*time.Second), true},
		"of another namespace": {lease("other", "b", 16*time.Second), false},
		"a write, no renewal":  {lease("ns", "a", 0), false},
	} {
		if got := p.Update(event.UpdateEvent{ObjectOld: lease("ns", "a", 0), ObjectNew: tc.is}); got != tc.want {
			t.Errorf("%s: %v", name, got)
		}
		// A renewal that wakes nobody is noted all the same: else a provider that stopped long
		// ago runs for one more Lease, from the first Machine that needs it.
		if ours := tc.is.Namespace == "ns"; ours != (len(noted) == 1 && noted[0] == tc.is) {
			t.Errorf("%s: noted %v", name, noted)
		}
		noted = nil
	}
	if !p.Create(event.CreateEvent{Object: lease("ns", "a", 0)}) || p.Create(event.CreateEvent{Object: lease("other", "a", 0)}) {
		t.Error("a new Lease of the namespace, and only that, wakes the Machines")
	}
	if len(noted) != 1 || noted[0].Namespace != "ns" {
		t.Errorf("of the new Leases, noted %v", noted)
	}
}
