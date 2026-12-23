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
	got = RecoveryStatus(shown, 3, Advancing(1), now)
	if got == nil || *got.Status.Epoch != 3 {
		t.Fatalf("got %+v, want the epoch written: the condition is unchanged, the epoch is not", got)
	}
}

func TestRecoveryStatusStampsTheGeneration(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	m := testMachine()
	m.Generation = 5
	m.Status.Epoch = 1
	got := RecoveryStatus(m, 1, Fencing(&runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost}}), now)
	if got == nil || *got.Status.Conditions[0].ObservedGeneration != 5 {
		t.Fatalf("got %+v, want the condition stamped with the Machine's generation 5", got)
	}

	shown := m.DeepCopy()
	shown.Status.Conditions = []metav1.Condition{{
		Type: computev1alpha1.ConditionRecovery, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonFencing,
		Message: *got.Status.Conditions[0].Message, ObservedGeneration: 4, LastTransitionTime: now,
	}}
	if got := RecoveryStatus(shown, 1, Fencing(&runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost}}), now); got == nil {
		t.Fatal("a condition stamped with an older generation was left as it is")
	}
}

func TestAwaitingOperatorNamesThePolicy(t *testing.T) {
	if c := AwaitingOperator(3, runtimev1alpha1.FenceReasonHostLost, true); !strings.Contains(c.Message, "is fenced") ||
		!strings.Contains(c.Message, string(computev1alpha1.RecoveryPolicyWait)) {
		t.Errorf("fenced: message %q, want the epoch fenced under the Wait policy", c.Message)
	}
	if c := AwaitingOperator(3, runtimev1alpha1.FenceReasonHostLost, false); !strings.Contains(c.Message, "is not recovered") ||
		!strings.Contains(c.Message, string(computev1alpha1.RecoveryPolicyManual)) {
		t.Errorf("not fenced: message %q, want the epoch not recovered under the Manual policy", c.Message)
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

// TestFencingNamesTheMissingExclusion: a recovery that waits for an operator's
// word says so, with the Fence, what it lacks and the annotation; any other
// failure does not ask for one.
func TestFencingNamesTheMissingExclusion(t *testing.T) {
	fence := func(change func(*runtimev1alpha1.Fence)) *runtimev1alpha1.Fence {
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e3"},
			Spec:       runtimev1alpha1.FenceSpec{Epoch: 3, Reason: runtimev1alpha1.FenceReasonHostLost, HostExclusionRequired: true, Enforcers: []string{"volumepool/a"}},
			Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerFailed,
				Message: "the lost host may still write: annotate this Fence " + runtimev1alpha1.AnnotationHostExclusionConfirmed + "=<your evidence>"}}},
		}
		if change != nil {
			change(f)
		}
		return f
	}
	const how = "annotate that Fence " + runtimev1alpha1.AnnotationHostExclusionConfirmed + "=<evidence>"
	for _, tt := range []struct {
		name   string
		change func(*runtimev1alpha1.Fence)
		want   []string
	}{
		{"no address", nil, []string{"Fence tenant-a/web.e3 ", "names no address of that host", how}},
		{"not enough of them", func(f *runtimev1alpha1.Fence) { f.Spec.HostAddresses = []string{"10.0.0.1"} }, []string{"names only its addresses 10.0.0.1:", how}},
		{"confirmed", func(f *runtimev1alpha1.Fence) {
			f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: "off"}
		}, nil},
		{"not required", func(f *runtimev1alpha1.Fence) { f.Spec.HostExclusionRequired = false }, nil},
		{"another failure", func(f *runtimev1alpha1.Fence) { f.Status.Enforcers[0].Message = "backend down" }, nil},
		{"no answer yet", func(f *runtimev1alpha1.Fence) { f.Status.Enforcers = nil }, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			msg := Fencing(fence(tt.change)).Message
			if tt.want == nil && strings.Contains(msg, "waits for the exclusion") {
				t.Fatalf("message %q asks for a confirmation", msg)
			}
			for _, w := range tt.want {
				if !strings.Contains(msg, w) {
					t.Errorf("message %q, want %q in it", msg, w)
				}
			}
		})
	}
}

func TestBackingOffAndInstanceGoneHaveTheirOwnReasons(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 2, Reason: runtimev1alpha1.FenceReasonHostLost}}
	if c := BackingOff(f, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC), 3); c.Reason != computev1alpha1.ReasonBackingOff {
		t.Errorf("BackingOff reason = %q, want %q", c.Reason, computev1alpha1.ReasonBackingOff)
	}
	// After burned attempts the advance skips their epochs: the message
	// names the epoch the advance sets (NextEpoch), not the fenced one's next.
	if c := BackingOff(f, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC), 5); !strings.Contains(c.Message, "it moves to epoch 5 at") {
		t.Errorf("BackingOff message = %q, want it to name epoch 5", c.Message)
	}
	if c := InstanceGone(f); c.Reason != computev1alpha1.ReasonInstanceGone {
		t.Errorf("InstanceGone reason = %q, want %q", c.Reason, computev1alpha1.ReasonInstanceGone)
	}
}

func TestAdvancingTo(t *testing.T) {
	if got := AdvancingTo(2, 5).Message; got != "epoch 2 is fenced; the Machine moved to epoch 5" {
		t.Errorf("AdvancingTo: %q", got)
	}
	if Advancing(2) != AdvancingTo(2, 3) {
		t.Error("Advancing moves to the next epoch")
	}
}

// TestAwaitingSourceAnswer: a recovery that waits for the operator while a
// rollback waits for the source's answer says both, and names the remedy.
func TestAwaitingSourceAnswer(t *testing.T) {
	c := AwaitingSourceAnswer(1, runtimev1alpha1.FenceReasonHostLost, false)
	if c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonAwaitingOperator ||
		!strings.Contains(c.Message, "the recovery policy is Manual") || !strings.Contains(c.Message, "waits for the source") ||
		!strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=1") {
		t.Errorf("Manual policy: %+v", c)
	}
	if c := AwaitingSourceAnswer(1, runtimev1alpha1.FenceReasonCellLost, true); !strings.Contains(c.Message, "its instance is gone") {
		t.Errorf("source gone: %+v", c)
	}
}

// TestNoHostFits: a copy every host of its cell rejected for want of room is
// the operator's, and the Recovery condition says what to do.
func TestNoHostFits(t *testing.T) {
	c := NoHostFits(2, "cell-a", "hosts h-a, h-b rejected it for want of room")
	if c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonAwaitingOperator ||
		!strings.Contains(c.Message, "no host of cell cell-a can fit epoch 2") || !strings.Contains(c.Message, "h-a, h-b") ||
		!strings.Contains(c.Message, "add capacity") || !strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=2") {
		t.Errorf("%+v", c)
	}
}

func TestRejectedEverywhere(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{}
	if RejectedEverywhere(inst) {
		t.Error("no condition")
	}
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
	if RejectedEverywhere(inst) {
		t.Error("a plain NoFit waits for room, as before")
	}
	inst.Status.Conditions[0].Reason = runtimev1alpha1.ReasonRejected
	if !RejectedEverywhere(inst) {
		t.Error("every host rejected it")
	}
}
