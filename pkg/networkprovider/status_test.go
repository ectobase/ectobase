// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestGrantStatus(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	zone := []metav1.LabelSelector{{MatchLabels: map[string]string{"zone": "a"}}}
	facts := grantFacts{liveMigration: true, promotedEpoch: 3, committedEpoch: 3,
		committedBinding: &runtimev1alpha1.NetworkBinding{Data: []byte("vtep-1"), Epoch: 3}}

	na := testGrant()
	obj := GrantStatus(na, runtimev1alpha1.GrantPhaseReady, zone, []byte("vni=42"), committed(na), facts, now)
	if obj == nil {
		t.Fatal("GrantStatus of a grant showing none of it = nil")
	}
	s := obj.Status
	if *obj.UID != "na-uid" || *s.Phase != runtimev1alpha1.GrantPhaseReady || string(s.Context) != "vni=42" ||
		len(s.AllowedTopology) != 1 || s.AllowedTopology[0].MatchLabels["zone"] != "a" {
		t.Errorf("status = %+v", s)
	}
	if !*s.LiveMigration || *s.PromotedEpoch != 3 || *s.CommittedEpoch != 3 {
		t.Errorf("facts = %v %v %v", *s.LiveMigration, *s.PromotedEpoch, *s.CommittedEpoch)
	}
	if b := s.CommittedBinding; b == nil || string(b.Data) != "vtep-1" || *b.Epoch != 3 {
		t.Errorf("committedBinding = %+v", b)
	}
	if s.Binding != nil {
		t.Error("the binding is the computelet's and the broker's, never the provider's")
	}
	if len(s.Conditions) != 1 || *s.Conditions[0].Type != runtimev1alpha1.ConditionReady || *s.Conditions[0].ObservedGeneration != 2 ||
		*s.Conditions[0].Status != metav1.ConditionTrue {
		t.Errorf("conditions = %v", s.Conditions)
	}

	By := func(name string, f func()) { t.Helper(); f() }
	By("nothing to write once na shows it", func() {
		na.Status.AllowedTopology = zone
		na.Status.LiveMigration, na.Status.PromotedEpoch, na.Status.CommittedEpoch = true, 3, 3
		na.Status.CommittedBinding = facts.committedBinding
		ready := committed(na)
		ready.Type, ready.ObservedGeneration, ready.LastTransitionTime = runtimev1alpha1.ConditionReady, 2, now
		na.Status.Conditions = []metav1.Condition{ready}
		later := metav1.NewTime(now.Add(time.Minute))
		if obj := GrantStatus(na, runtimev1alpha1.GrantPhaseReady, zone, []byte("vni=42"), committed(na), facts, later); obj != nil {
			t.Errorf("GrantStatus of a grant showing it = %+v, want nil", obj.Status)
		}
	})
	By("zero facts and an empty context are left out", func() {
		obj := GrantStatus(testGrant(), runtimev1alpha1.GrantPhaseConstrained, nil, nil, pending(), grantFacts{}, now)
		if obj.Status.LiveMigration != nil || obj.Status.PromotedEpoch != nil || obj.Status.CommittedEpoch != nil || obj.Status.CommittedBinding != nil || obj.Status.Context != nil ||
			len(obj.Status.AllowedTopology) != 0 {
			t.Errorf("status = %+v", obj.Status)
		}
	})
}

func TestHeldGrant(t *testing.T) {
	held := func(reason string, generation int64) bool {
		na := testGrant()
		na.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, ObservedGeneration: generation}}
		return HeldGrant(na)
	}
	if !held(runtimev1alpha1.ReasonSuperseded, 1) {
		t.Error("a superseded grant is not held")
	}
	if !held(runtimev1alpha1.ReasonInvalid, 2) || held(runtimev1alpha1.ReasonInvalid, 1) {
		t.Error("an invalid grant is held at its generation only")
	}
	if !held(runtimev1alpha1.ReasonDelegationEnded, 2) || !held(runtimev1alpha1.ReasonDelegatedRangeExceeded, 2) {
		t.Error("a refusal that never ends is not held")
	}
	if held(runtimev1alpha1.ReasonNotDelegated, 2) || held(runtimev1alpha1.ReasonDelegatedToAnother, 2) {
		t.Error("a refusal that can end is held")
	}
	if held(runtimev1alpha1.ReasonBindingConflict, 2) || held(runtimev1alpha1.ReasonConflict, 2) {
		t.Error("a conflict is retried, never held")
	}
	if HeldGrant(testGrant()) {
		t.Error("a grant without Ready is held")
	}
}
