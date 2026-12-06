// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestRecoveryStatus(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	earlier := metav1.NewTime(time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC))
	m := testMachine()
	m.ResourceVersion = "7"
	m.Status.Epoch = 1

	got := RecoveryStatus(m, 2, Advancing(1), now)
	if got == nil {
		t.Fatal("RecoveryStatus = nil, want the advance")
	}
	if *got.UID != "m-uid" || *got.ResourceVersion != "7" {
		t.Errorf("guarded by uid %v and resourceVersion %v, want m-uid and 7", *got.UID, *got.ResourceVersion)
	}
	if *got.Status.Epoch != 2 {
		t.Errorf("epoch = %d, want 2", *got.Status.Epoch)
	}
	c := got.Status.Conditions[0]
	if *c.Type != computev1alpha1.ConditionRecovery || *c.Status != metav1.ConditionFalse || *c.Reason != computev1alpha1.ReasonAdvancing ||
		!c.LastTransitionTime.Equal(&now) {
		t.Errorf("condition = %+v, want Recovery=False/Advancing at now", c)
	}

	shown := m.DeepCopy()
	shown.Status.Epoch = 2
	shown.Status.Conditions = []metav1.Condition{{
		Type: computev1alpha1.ConditionRecovery, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonAdvancing,
		Message: Advancing(1).Message, LastTransitionTime: earlier,
	}}
	if got := RecoveryStatus(shown, 2, Advancing(1), now); got != nil {
		t.Fatalf("an unchanged status was written again: %+v", got)
	}
	got = RecoveryStatus(shown, 2, Fencing(&runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 2, Reason: runtimev1alpha1.FenceReasonManual}}), now)
	if got == nil || !got.Status.Conditions[0].LastTransitionTime.Equal(&earlier) {
		t.Fatalf("got %+v, want the transition time kept while the status stays False", got)
	}
	got = RecoveryStatus(shown, 2, Recovered(2), now)
	if got == nil || *got.Status.Conditions[0].Status != metav1.ConditionTrue || !got.Status.Conditions[0].LastTransitionTime.Equal(&now) {
		t.Fatalf("got %+v, want Recovered at now", got)
	}
}

func TestFencingNamesWhatItWaitsFor(t *testing.T) {
	f := &runtimev1alpha1.Fence{
		Spec: runtimev1alpha1.FenceSpec{Epoch: 3, Reason: runtimev1alpha1.FenceReasonHostLost, Enforcers: []string{"evpn", "volumepool/a"}},
		Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{
			{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerFailed, Message: "backend down"},
		}},
	}
	c := Fencing(f)
	if c.Reason != computev1alpha1.ReasonFenceFailed || !strings.Contains(c.Message, "volumepool/a: backend down") || !strings.Contains(c.Message, "waiting for: evpn") {
		t.Fatalf("condition = %+v, want FenceFailed naming the failure and the missing enforcer", c)
	}
	f.Status.Enforcers = nil
	if c := Fencing(f); c.Reason != computev1alpha1.ReasonFencing || !strings.Contains(c.Message, "waiting for: evpn, volumepool/a") {
		t.Fatalf("condition = %+v, want Fencing waiting for both", c)
	}
	if c := AwaitingOperator(3, runtimev1alpha1.FenceReasonHostLost, true); c.Reason != computev1alpha1.ReasonAwaitingOperator ||
		!strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=3") {
		t.Fatalf("condition = %+v, want AwaitingOperator naming the annotation", c)
	}
}
