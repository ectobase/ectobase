// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestVolumesAuthorized: a refusal of a volume's provider makes
// VolumesAuthorized False with the grant's reason, naming the volume, and
// leaves VolumesReady alone; the condition goes with the refusal.
func TestVolumesAuthorized(t *testing.T) {
	grant := func(volume string, status metav1.ConditionStatus, reason, message string) runtimev1alpha1.VolumeAttachment {
		va := runtimev1alpha1.VolumeAttachment{Spec: runtimev1alpha1.VolumeAttachmentSpec{Volume: volume}}
		va.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonConflict}}
		if status != "" {
			va.Status.Conditions = append(va.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionAuthorized, Status: status, Reason: reason, Message: message})
		}
		return va
	}
	if c := VolumesAuthorized([]runtimev1alpha1.VolumeAttachment{grant("root", "", "", ""),
		grant("data", metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized, "")}, 3); c != nil {
		t.Fatalf("VolumesAuthorized without a refusal = %+v, want nil", c)
	}
	refused := VolumesAuthorized([]runtimev1alpha1.VolumeAttachment{grant("root", metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized, ""),
		grant("data", metav1.ConditionFalse, runtimev1alpha1.ReasonPreviousBindingNotRevoked, "host-a still has it"),
		grant("logs", metav1.ConditionFalse, runtimev1alpha1.ReasonIntegrityIncident, "incident 7")}, 3)
	if refused == nil || refused.Type != computev1alpha1.ConditionVolumesAuthorized || refused.Status != metav1.ConditionFalse ||
		refused.Reason != runtimev1alpha1.ReasonPreviousBindingNotRevoked || refused.Message != "volume data: host-a still has it; volume logs: incident 7" {
		t.Fatalf("VolumesAuthorized = %+v", refused)
	}
	for _, reason := range []string{runtimev1alpha1.ReasonReleaseRequired, runtimev1alpha1.ReasonReleaseUnsure} {
		held := VolumesAuthorized([]runtimev1alpha1.VolumeAttachment{grant("data", metav1.ConditionFalse, runtimev1alpha1.ReasonProviderNotReady, "down"),
			grant("logs", metav1.ConditionFalse, reason, "it has holder x")}, 3)
		if want := "volume data: down; volume logs: it has holder x. If the earlier holder does not let go, an operator can cut it off by annotating this Machine with compute.ectobase.dev/recover=3"; held == nil || held.Reason != runtimev1alpha1.ReasonProviderNotReady || held.Message != want {
			t.Fatalf("VolumesAuthorized with %s = %+v, want the message %q", reason, held, want)
		}
	}

	m := testMachine()
	now := metav1.NewTime(time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC))
	got := ProjectStatusWith(m, nil, VolumesReady(nil), nil, refused, now)
	if got == nil || len(got.Status.Conditions) != 2 || *got.Status.Conditions[0].Status != metav1.ConditionTrue ||
		*got.Status.Conditions[1].Type != computev1alpha1.ConditionVolumesAuthorized {
		t.Fatalf("ProjectStatusWith = %+v", got)
	}
	shown := m.DeepCopy()
	shown.Status.State = computev1alpha1.MachineStatePending
	meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionVolumesReady, Status: metav1.ConditionTrue,
		Reason: computev1alpha1.ReasonVolumesReady, Message: VolumesReady(nil).Message, LastTransitionTime: now})
	meta.SetStatusCondition(&shown.Status.Conditions, *refused)
	if got := ProjectStatusWith(shown, nil, VolumesReady(nil), nil, refused, now); got != nil {
		t.Errorf("ProjectStatusWith of a Machine showing it = %+v, want nil", got)
	}
	if got := ProjectStatusWith(shown, nil, VolumesReady(nil), nil, nil, now); got == nil || len(got.Status.Conditions) != 1 {
		t.Errorf("ProjectStatusWith once authorized = %+v, want VolumesAuthorized left out", got)
	}
	shown.Status.State, shown.Status.Host = computev1alpha1.MachineStateRunning, "host-1"
	if got := ProjectFenced(shown, nil); got == nil || len(got.Status.Conditions) != 2 {
		t.Errorf("ProjectFenced = %+v, want the conditions as shown", got)
	}
}

// TestStatusKeepsEveryCondition: an instance without a host, a refused
// volume and a network problem show at once, and a fenced epoch's frozen
// status keeps them all.
func TestStatusKeepsEveryCondition(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC))
	want := []string{computev1alpha1.ConditionVolumesReady, computev1alpha1.ConditionNetworkReady, computev1alpha1.ConditionHostScheduled, computev1alpha1.ConditionVolumesAuthorized}
	inst := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
		Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, Message: "no host fits"}}}}
	refused := &metav1.Condition{Type: computev1alpha1.ConditionVolumesAuthorized, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonIntegrityIncident, Message: "volume data: incident 7"}
	m := testMachine()
	got := ProjectStatusWith(m, inst, VolumesReady(nil), &metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonClassNotFound, Message: "interface eth0"}, refused, now)
	if got == nil || len(got.Status.Conditions) != len(want) {
		t.Fatalf("ProjectStatusWith = %+v, want %v", got, want)
	}
	shown := m.DeepCopy()
	shown.Status.State, shown.Status.Host = computev1alpha1.MachineStateRunning, "host-1"
	for i, c := range got.Status.Conditions {
		if *c.Type != want[i] {
			t.Errorf("condition %d = %s, want %s", i, *c.Type, want[i])
		}
		meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{Type: *c.Type, Status: *c.Status, Reason: *c.Reason, Message: *c.Message, LastTransitionTime: now})
	}
	fenced := ProjectFenced(shown, nil)
	if fenced == nil || len(fenced.Status.Conditions) != len(want) {
		t.Fatalf("ProjectFenced = %+v, want %v kept", fenced, want)
	}
	for i, c := range fenced.Status.Conditions {
		if *c.Type != want[i] {
			t.Errorf("fenced: condition %d = %s, want %s", i, *c.Type, want[i])
		}
	}
}
