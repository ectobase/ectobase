// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestNoProvider(t *testing.T) {
	pending := &runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Plugin: "ghost.test"}}
	c := NoProvider(pending, false)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonNoProvider || c.Message != `no networkpoollet serves plugin "ghost.test": no live Lease network-plugin.ghost.test` {
		t.Fatalf("NoProvider(pending, not served) = %+v", c)
	}
	if NoProvider(pending, true) != nil {
		t.Fatal("a served plugin is no NoProvider")
	}
	constrained := pending.DeepCopy()
	constrained.Status.Phase = runtimev1alpha1.GrantPhaseConstrained
	if NoProvider(constrained, false) != nil {
		t.Fatal("a grant a provider moved on is no NoProvider")
	}
	if c := NoProvider(&runtimev1alpha1.NetworkAttachment{}, false); c == nil || c.Message != "the grant names no network plugin" {
		t.Fatalf("no plugin: %+v", c)
	}
}
