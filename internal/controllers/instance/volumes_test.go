// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

func attachment(machine string, uid types.UID, deleting bool) runtimev1alpha1.VolumeAttachment {
	va := runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{
		Name: machine + ".e1.data",
		Labels: map[string]string{
			runtimev1alpha1.LabelMachine:    machine,
			runtimev1alpha1.LabelMachineUID: string(uid),
		},
	}}
	if deleting {
		now := metav1.Now()
		va.DeletionTimestamp = &now
	}
	return va
}

func TestHolders(t *testing.T) {
	tests := []struct {
		name     string
		attached []runtimev1alpha1.VolumeAttachment
		want     []Holder
	}{
		{name: "nobody", want: nil},
		{name: "another Machine blocks", attached: []runtimev1alpha1.VolumeAttachment{attachment("db", "db-uid", false)}, want: []Holder{{Machine: "db"}}},
		{name: "the same Machine passes", attached: []runtimev1alpha1.VolumeAttachment{attachment("web", "web-uid", false)}, want: nil},
		{name: "the same Machine's terminating attachment passes", attached: []runtimev1alpha1.VolumeAttachment{attachment("web", "web-uid", true)}, want: nil},
		{
			name:     "a terminating attachment blocks until it is gone",
			attached: []runtimev1alpha1.VolumeAttachment{attachment("db", "db-uid", true)},
			want:     []Holder{{Machine: "db", Releasing: true}},
		},
		{
			name:     "a holder with a live attachment is not releasing",
			attached: []runtimev1alpha1.VolumeAttachment{attachment("db", "db-uid", true), attachment("db", "db-uid", false)},
			want:     []Holder{{Machine: "db"}},
		},
		{
			name:     "an earlier incarnation of the same name blocks",
			attached: []runtimev1alpha1.VolumeAttachment{attachment("web", "old-web-uid", false)},
			want:     []Holder{{Machine: "web"}},
		},
		{
			name: "every holder once, sorted",
			attached: []runtimev1alpha1.VolumeAttachment{
				attachment("db", "db-uid", false), attachment("api", "api-uid", true), attachment("db", "db-uid", false),
			},
			want: []Holder{{Machine: "api", Releasing: true}, {Machine: "db"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Holders(tt.attached, "web-uid"); !slices.Equal(got, tt.want) {
				t.Fatalf("Holders = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestInUseMessage(t *testing.T) {
	got := InUseMessage("shared", []Holder{{Machine: "api", Releasing: true}, {Machine: "db"}})
	const want = "Volume shared is attached to Machine api (releasing it), Machine db"
	if got != want {
		t.Fatalf("InUseMessage = %q, want %q", got, want)
	}
}

func TestVolumesReady(t *testing.T) {
	ready := VolumesReady(nil)
	if ready.Type != computev1alpha1.ConditionVolumesReady || ready.Status != metav1.ConditionTrue || ready.Reason != computev1alpha1.ReasonVolumesReady {
		t.Fatalf("VolumesReady(nil) = %+v, want True/VolumesReady", ready)
	}

	got := VolumesReady([]VolumeIssue{
		{Volume: "data", Reason: computev1alpha1.ReasonVolumeInUse, Message: "Volume shared is attached to Machine db"},
		{Volume: "logs", Reason: computev1alpha1.ReasonVolumeNotFound, Message: "Volume web-logs does not exist"},
	})
	if got.Status != metav1.ConditionFalse || got.Reason != computev1alpha1.ReasonVolumeInUse {
		t.Fatalf("got %+v, want False with the first issue's reason", got)
	}
	const want = "volume data: Volume shared is attached to Machine db; volume logs: Volume web-logs does not exist"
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
