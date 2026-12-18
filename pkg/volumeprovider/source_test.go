// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

var testDigest = "sha256:" + strings.Repeat("a", 64)

// imageSource is a source importing the OCI disk artifact at ref.
func imageSource(ref string) *storagev1alpha1.VolumeSource {
	return &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{Reference: ref}}
}

func TestCreateVolumeRequestCarriesTheSource(t *testing.T) {
	class := &storagev1alpha1.VolumeClass{}
	req, err := CreateVolumeRequest(testVolume(), class)
	if err != nil || req.GetSource() != nil {
		t.Fatalf("an unsourced Volume: %v, %v; want no source", req, err)
	}

	vol := testVolume()
	vol.Spec.Source = imageSource("ubuntu@" + testDigest)
	req, err = CreateVolumeRequest(vol, class)
	if err != nil {
		t.Fatal(err)
	}
	oci := req.GetSource().GetOci()
	if oci.GetReference() != "docker.io/library/ubuntu@"+testDigest || oci.GetDigest() != testDigest || oci.GetRegistryAuth() != nil {
		t.Fatalf("source %v, want the normalized reference, its digest, and no credentials", oci)
	}

	vol.Spec.Source = imageSource("registry.example.com/disks/ubuntu:24.04")
	req, err = CreateVolumeRequest(vol, class)
	if err != nil || req.GetSource().GetOci().GetReference() != "registry.example.com/disks/ubuntu:24.04" || req.GetSource().GetOci().GetDigest() != "" {
		t.Fatalf("a tagged source: %v, %v; want the reference and no digest", req.GetSource(), err)
	}

	for _, bad := range []*storagev1alpha1.VolumeSource{imageSource("registry.example.com/disks/ubuntu"), {}} {
		vol.Spec.Source = bad
		if _, err := CreateVolumeRequest(vol, class); !errors.Is(err, computelet.ErrInvalid) {
			t.Fatalf("source %+v: got %v, want ErrInvalid", bad, err)
		}
	}
}

func TestSourceRegistry(t *testing.T) {
	for ref, want := range map[string]string{
		"registry.example.com:5000/disk:1": "registry.example.com:5000",
		"ubuntu:24.04":                     "docker.io",
	} {
		got, err := SourceRegistry(imageSource(ref))
		if err != nil || got != want {
			t.Errorf("SourceRegistry(%s) = %q, %v; want %q", ref, got, err, want)
		}
	}
}

func TestCreatedPhase(t *testing.T) {
	plain := testVolume()
	sourced := testVolume()
	sourced.Spec.Source = imageSource("registry.example.com/disks/ubuntu:24.04")
	info := func(state volumeruntimev1alpha1.VolumeState, reason, message string) *volumeruntimev1alpha1.VolumeInfo {
		return &volumeruntimev1alpha1.VolumeInfo{VolumeId: "v-uid", SizeBytes: 10 * gi, State: state, Reason: reason, Message: message}
	}
	const (
		unspecified  = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_UNSPECIFIED
		provisioning = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING
		ready        = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY
		failed       = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED
	)
	tests := []struct {
		name            string
		vol             *storagev1alpha1.Volume
		info            *volumeruntimev1alpha1.VolumeInfo
		phase           storagev1alpha1.VolumePhase
		status          metav1.ConditionStatus
		reason, message string
	}{
		{"ready", plain, info(ready, "", ""), storagev1alpha1.VolumePhaseAvailable, metav1.ConditionTrue, storagev1alpha1.ReasonReady, available().Message},
		{"no state reported", plain, info(unspecified, "", ""), storagev1alpha1.VolumePhaseAvailable, metav1.ConditionTrue, storagev1alpha1.ReasonReady, available().Message},
		{"provisioning", plain, info(provisioning, "", ""), storagev1alpha1.VolumePhaseProvisioning, metav1.ConditionFalse, storagev1alpha1.ReasonProvisioning, "the volume is being created"},
		{"importing", sourced, info(provisioning, "", "importing"), storagev1alpha1.VolumePhaseProvisioning, metav1.ConditionFalse, storagev1alpha1.ReasonImporting,
			"the volume is being imported from registry.example.com/disks/ubuntu:24.04"},
		{"imported", sourced, info(ready, "", ""), storagev1alpha1.VolumePhaseAvailable, metav1.ConditionTrue, storagev1alpha1.ReasonReady, available().Message},
		{"too large", sourced, info(failed, eristatus.ReasonSourceTooLarge, "the disk is 2 TiB"), storagev1alpha1.VolumePhaseFailed, metav1.ConditionFalse,
			storagev1alpha1.ReasonSourceTooLarge, "the disk is 2 TiB"},
		{"rejected", sourced, info(failed, eristatus.ReasonSourceInvalid, "the disk has a backing file"), storagev1alpha1.VolumePhaseFailed, metav1.ConditionFalse,
			storagev1alpha1.ReasonSourceRejected, "the disk has a backing file"},
		{"not pulled", sourced, info(failed, "", "manifest unknown"), storagev1alpha1.VolumePhaseFailed, metav1.ConditionFalse,
			storagev1alpha1.ReasonSourcePullFailed, "manifest unknown"},
		{"failed without a message", sourced, info(failed, "", ""), storagev1alpha1.VolumePhaseFailed, metav1.ConditionFalse,
			storagev1alpha1.ReasonSourcePullFailed, "the backend reports the volume failed"},
		{"failed without a source", plain, info(failed, "", "out of space"), storagev1alpha1.VolumePhaseFailed, metav1.ConditionFalse,
			storagev1alpha1.ReasonInvalid, "out of space"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			phase, c := CreatedPhase(tt.vol, tt.info)
			if phase != tt.phase || c.Status != tt.status || c.Reason != tt.reason || c.Message != tt.message {
				t.Fatalf("CreatedPhase = %s, %s/%s %q; want %s, %s/%s %q", phase, c.Status, c.Reason, c.Message, tt.phase, tt.status, tt.reason, tt.message)
			}
		})
	}
}
