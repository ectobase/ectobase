// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/pkg/computelet"
)

func TestInUse(t *testing.T) {
	if !InUse(fmt.Errorf("deleting volume: %w", eristatus.InUse("still published"))) {
		t.Fatal("a wrapped IN_USE was not recognized")
	}
	if InUse(status.Error(codes.Unavailable, "down")) {
		t.Fatal("Unavailable is not IN_USE")
	}
}

func TestVolumeReason(t *testing.T) {
	for outcome, want := range map[computelet.Outcome]string{
		computelet.Transient:  "",
		computelet.Superseded: "", // a volume has no epoch: treated as transient
		computelet.Conflict:   storagev1alpha1.ReasonConflict,
		computelet.Invalid:    storagev1alpha1.ReasonInvalid,
	} {
		if got := VolumeReason(outcome); got != want {
			t.Errorf("VolumeReason(%s) = %q, want %q", outcome, got, want)
		}
	}
}

func TestFailedPhase(t *testing.T) {
	for phase, want := range map[storagev1alpha1.VolumePhase]storagev1alpha1.VolumePhase{
		"":                                      storagev1alpha1.VolumePhaseFailed,
		storagev1alpha1.VolumePhasePending:      storagev1alpha1.VolumePhaseFailed,
		storagev1alpha1.VolumePhaseProvisioning: storagev1alpha1.VolumePhaseFailed,
		storagev1alpha1.VolumePhaseAvailable:    storagev1alpha1.VolumePhaseAvailable,
	} {
		if got := FailedPhase(phase); got != want {
			t.Errorf("FailedPhase(%q) = %q, want %q", phase, got, want)
		}
	}
}

func TestVolumeLost(t *testing.T) {
	if !VolumeLost(fmt.Errorf("publishing: %w", status.Error(codes.NotFound, "volume v not found"))) {
		t.Fatal("a wrapped NotFound was not recognized")
	}
	if VolumeLost(fmt.Errorf("publishing: %w", eristatus.Conflict("taken"))) || VolumeLost(status.Error(codes.Unavailable, "down")) {
		t.Fatal("only NotFound tells of a lost volume")
	}
}

func TestFailureReason(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("creating volume: %w", eristatus.SourceTooLarge("the disk is 2 TiB")), storagev1alpha1.ReasonSourceTooLarge},
		{eristatus.Conflict("taken"), storagev1alpha1.ReasonConflict},
		{status.Error(codes.InvalidArgument, "bad"), storagev1alpha1.ReasonInvalid},
		{status.Error(codes.Unavailable, "down"), ""},
	} {
		if got := FailureReason(tc.err); got != tc.want {
			t.Errorf("FailureReason(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
