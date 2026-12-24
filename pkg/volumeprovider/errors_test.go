// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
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

// TestRefusalReason: every refusal of the contract has its reason, and an
// error that is none leaves the grant as it is.
func TestRefusalReason(t *testing.T) {
	refused := func(reason string) error { return eristatus.New(codes.FailedPrecondition, reason, "no") }
	for _, tc := range []struct {
		err  error
		want string
	}{
		{refused(eristatus.ReasonStaleBindingRevision), runtimev1alpha1.ReasonStaleBindingRevision},
		{refused(eristatus.ReasonBindingRevisionConflict), runtimev1alpha1.ReasonBindingRevisionConflict},
		{refused(eristatus.ReasonPreviousBindingNotRevoked), runtimev1alpha1.ReasonPreviousBindingNotRevoked},
		{refused(eristatus.ReasonHostNotAuthorized), runtimev1alpha1.ReasonHostNotAuthorized},
		{refused(eristatus.ReasonStaleHostIncarnation), runtimev1alpha1.ReasonStaleHostIncarnation},
		{eristatus.GenerationEnded("ended"), runtimev1alpha1.ReasonGenerationEnded},
		{refused(eristatus.ReasonProviderNotReady), runtimev1alpha1.ReasonProviderNotReady},
		{refused(eristatus.ReasonIntegrityIncident), runtimev1alpha1.ReasonIntegrityIncident},
		{eristatus.ModeConflict("held as a target"), runtimev1alpha1.ReasonConflict},
		{eristatus.StaleEpoch("stale"), runtimev1alpha1.ReasonSuperseded},
		{eristatus.New(codes.FailedPrecondition, eristatus.ReasonFenced, "fenced"), runtimev1alpha1.ReasonSuperseded},
		{status.Error(codes.InvalidArgument, "bad"), runtimev1alpha1.ReasonInvalid},
		{status.Error(codes.Unavailable, "down"), ""},
		{status.Error(codes.NotFound, "not published"), ""},
		{status.Error(codes.FailedPrecondition, "a refusal without a reason"), ""},
	} {
		if got := RefusalReason(tc.err); got != tc.want {
			t.Errorf("RefusalReason(%v) = %q, want %q", tc.err, got, tc.want)
		}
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
