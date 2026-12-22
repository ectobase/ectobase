// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providerreport

import (
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestLeaseFactsAreApart: a renewal keeps the sequence and an advance keeps
// the renewal, whichever comes first; another process goes on from the
// stored sequence.
func TestLeaseFactsAreApart(t *testing.T) {
	c := crfake.NewClientBuilder().Build()
	stored := func() *coordinationv1.Lease {
		t.Helper()
		lease := &coordinationv1.Lease{}
		if err := c.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "volume-pool.a"}, lease); err != nil {
			t.Fatal(err)
		}
		return lease
	}
	process := func() *Lease { return &Lease{Client: c, Reader: c, Namespace: "ns", Name: "volume-pool.a"} }

	a := process()
	for range 2 {
		if err := a.Advance(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.renew(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	lease := stored()
	if Sequence(lease) != 2 || lease.Spec.RenewTime == nil {
		t.Fatalf("after a renewal: sequence %d, renewTime %v; want 2, renewed", Sequence(lease), lease.Spec.RenewTime)
	}

	b := process()
	if err := b.renew(t.Context(), "b"); err != nil {
		t.Fatal(err)
	}
	renewed := stored().Spec.RenewTime
	if err := b.Advance(t.Context()); err != nil {
		t.Fatal(err)
	}
	lease = stored()
	if Sequence(lease) != 3 || *lease.Spec.HolderIdentity != "b" || !lease.Spec.RenewTime.Equal(renewed) {
		t.Fatalf("another process: sequence %d, spec %+v; want 3, held by b", Sequence(lease), lease.Spec)
	}
}

func TestSequence(t *testing.T) {
	for value, want := range map[string]int64{"": 0, "7": 7, "-1": 0, "x": 0} {
		lease := &coordinationv1.Lease{}
		lease.Annotations = map[string]string{runtimev1alpha1.AnnotationAssessmentSequence: value}
		if got := Sequence(lease); got != want {
			t.Errorf("Sequence(%q) = %d, want %d", value, got, want)
		}
	}
}
