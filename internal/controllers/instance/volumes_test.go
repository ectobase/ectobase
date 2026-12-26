// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

func TestVolumesReady(t *testing.T) {
	ready := VolumesReady(nil)
	if ready.Type != computev1alpha1.ConditionVolumesReady || ready.Status != metav1.ConditionTrue || ready.Reason != computev1alpha1.ReasonVolumesReady {
		t.Fatalf("VolumesReady(nil) = %+v, want True/VolumesReady", ready)
	}

	got := VolumesReady([]VolumeIssue{
		{Volume: "data", Reason: computev1alpha1.ReasonVolumeInUse, Message: "Volume shared is held by Machine db"},
		{Volume: "logs", Reason: computev1alpha1.ReasonVolumeNotFound, Message: "Volume web-logs does not exist"},
	})
	if got.Status != metav1.ConditionFalse || got.Reason != computev1alpha1.ReasonVolumeInUse {
		t.Fatalf("got %+v, want False with the first issue's reason", got)
	}
	const want = "volume data: Volume shared is held by Machine db; volume logs: Volume web-logs does not exist"
	if got.Message != want {
		t.Fatalf("message %q, want %q", got.Message, want)
	}
}

// TestVolumesUnserved: a grant whose provider does not run, or is not ready,
// makes VolumesReady False, naming the volume; every other grant gives no
// condition.
func TestVolumesUnserved(t *testing.T) {
	grant := func(volume string, conds ...metav1.Condition) runtimev1alpha1.VolumeAttachment {
		return runtimev1alpha1.VolumeAttachment{Spec: runtimev1alpha1.VolumeAttachmentSpec{Volume: volume},
			Status: runtimev1alpha1.VolumeAttachmentStatus{Conditions: conds}}
	}
	cond := func(typ string, status metav1.ConditionStatus, reason string) metav1.Condition {
		return metav1.Condition{Type: typ, Status: status, Reason: reason, Message: reason + " of pool-a"}
	}
	none := cond(runtimev1alpha1.ConditionProviderAvailable, metav1.ConditionFalse, runtimev1alpha1.ReasonNoProvider)
	out := cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonProviderUnavailable)
	pending := cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonPending)
	ready := cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, "Ready")

	for _, tc := range []struct {
		name            string
		vols            []runtimev1alpha1.VolumeAttachment
		reason, message string
	}{
		{"no grants", nil, "", ""},
		{"nothing said, Pending or Ready", []runtimev1alpha1.VolumeAttachment{grant("a"), grant("b", pending), grant("c", ready)}, "", ""},
		{"not ready", []runtimev1alpha1.VolumeAttachment{grant("a", ready), grant("b", out), grant("c", out)},
			computev1alpha1.ReasonProviderUnavailable, "volume b: ProviderUnavailable of pool-a; volume c: ProviderUnavailable of pool-a"},
		{"not running", []runtimev1alpha1.VolumeAttachment{grant("a", none)}, computev1alpha1.ReasonNoProvider, "volume a: NoProvider of pool-a"},
		{"not ready, then not running", []runtimev1alpha1.VolumeAttachment{grant("a", out, none)}, computev1alpha1.ReasonNoProvider, "volume a: NoProvider of pool-a"},
		{"NoProvider wins", []runtimev1alpha1.VolumeAttachment{grant("a", out), grant("b", none)}, computev1alpha1.ReasonNoProvider, "volume b: NoProvider of pool-a"},
	} {
		c := VolumesUnserved(tc.vols)
		if tc.reason == "" {
			if c != nil {
				t.Errorf("%s: %+v, want nil", tc.name, c)
			}
			continue
		}
		if c == nil || c.Type != computev1alpha1.ConditionVolumesReady || c.Status != metav1.ConditionFalse || c.Reason != tc.reason || c.Message != tc.message {
			t.Errorf("%s: %+v, want False/%s %q", tc.name, c, tc.reason, tc.message)
		}
	}
}

func TestPlacedPool(t *testing.T) {
	vol := &storagev1alpha1.Volume{}
	if got := PlacedPool(vol); got != "" {
		t.Fatalf("PlacedPool of an unplaced Volume = %q", got)
	}
	vol.Status.VolumePoolRef = &storagev1alpha1.LocalObjectReference{Name: "vpool-a"}
	if got := PlacedPool(vol); got != "vpool-a" {
		t.Fatalf("PlacedPool = %q, want vpool-a", got)
	}
}
