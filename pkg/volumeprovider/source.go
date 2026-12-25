// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"fmt"

	"github.com/distribution/reference"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
	"github.com/ectobase/ectobase/pkg/ociref"
)

// SourceRequest is the ERI source of src, nil for none: its OCI reference,
// normalized, and the digest the reference pins. The registry's credentials
// are added from the pull Secret when the volume is created.
func SourceRequest(src *storagev1alpha1.VolumeSource) (*volumeruntimev1alpha1.VolumeSource, error) {
	if src == nil {
		return nil, nil
	}
	ref, err := parseSource(src)
	if err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.VolumeSource{Kind: &volumeruntimev1alpha1.VolumeSource_Oci{Oci: &volumeruntimev1alpha1.OCIImage{
		Reference: ref.String(),
		Digest:    ociref.Digest(ref),
	}}}, nil
}

// SourceRegistry is the registry src's reference names, as the pull
// Secret's credentials are looked up by it.
func SourceRegistry(src *storagev1alpha1.VolumeSource) (string, error) {
	ref, err := parseSource(src)
	if err != nil {
		return "", err
	}
	return ociref.Registry(ref), nil
}

// parseSource parses src's reference. Validation has checked it; one that
// does not parse here is invalid.
func parseSource(src *storagev1alpha1.VolumeSource) (reference.Named, error) {
	if src.Image == nil {
		return nil, fmt.Errorf("%w: the volume's source names no image", computelet.ErrInvalid)
	}
	ref, err := ociref.Parse(src.Image.Reference)
	if err != nil {
		return nil, fmt.Errorf("%w: source image %q: %v", computelet.ErrInvalid, src.Image.Reference, err)
	}
	return ref, nil
}

// SourceRefused is the message of a sourced Volume's Ready=False/
// SourceInvalid while its pool does not import OCI disks.
func SourceRefused(pool string) string {
	return fmt.Sprintf("pool %s does not import OCI sources", pool)
}

// Accepted reports whether vol's backend has its volume: a CreateVolume
// answered, and its handle was recorded. A sourced Volume's import has then
// started, so a missing or unusable pull Secret no longer blocks the polls.
//
// Decision: the handle, not Ready's Importing reason, says the backend has
// the volume. Importing is overwritten by any later outcome (a Conflict, a
// SourcePullFailed), the handle only by the next CreateVolume answer.
func Accepted(vol *storagev1alpha1.Volume) bool {
	return vol.Status.Handle != ""
}

// PolledWithoutCredentials is Ready's message, after an accepted import was
// polled without credentials because its pull Secret is unusable (secretErr):
// the backend's message, then the Secret's problem. The backend needs no
// credentials to report a READY import, so a READY volume shows none.
//
// Decision: a PROVISIONING answer keeps Importing, and FAILED keeps the
// reason CreatedPhase gives; the Secret's problem is only added to the
// message. Neither answer tells whether the backend needed the credentials
// (an interrupted import is resumed with the polling call's), so the Volume
// says what it was polled without rather than blaming the Secret.
func PolledWithoutCredentials(message string, secretErr error) string {
	return fmt.Sprintf("%s (polled without credentials: %v)", message, secretErr)
}

// CreatedPhase is vol's phase and Ready after CreateVolume answered info:
//   - PROVISIONING: Provisioning; Importing for a Volume with a source
//   - FAILED: Failed, with the reason FailedReason gives and the backend's
//     message
//   - READY, and UNSPECIFIED from a backend that reports no state: Available
func CreatedPhase(vol *storagev1alpha1.Volume, info *volumeruntimev1alpha1.VolumeInfo) (storagev1alpha1.VolumePhase, metav1.Condition) {
	switch info.GetState() {
	case volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING:
		if src := vol.Spec.Source; src != nil && src.Image != nil {
			return storagev1alpha1.VolumePhaseProvisioning, notReady(storagev1alpha1.ReasonImporting,
				fmt.Sprintf("the volume is being imported from %s", src.Image.Reference))
		}
		return storagev1alpha1.VolumePhaseProvisioning, notReady(storagev1alpha1.ReasonProvisioning, "the volume is being created")
	case volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED:
		message := info.GetMessage()
		if message == "" {
			message = "the backend reports the volume failed"
		}
		return storagev1alpha1.VolumePhaseFailed, notReady(FailedReason(vol, info), message)
	default:
		return storagev1alpha1.VolumePhaseAvailable, available()
	}
}

// FailedReason is the Ready reason of a Volume its backend reports FAILED:
// SourceTooLarge or SourceRejected when the backend says so
// (SOURCE_TOO_LARGE, SOURCE_INVALID), SourcePullFailed for any other failed
// import, and Invalid for a Volume without a source.
//
// Decision: SOURCE_INVALID is SourceRejected, not SourceInvalid. SourceInvalid
// is the backstop's: the pool does not import the source's kind, the phase is
// kept and it is retried. SourceRejected is final: the backend read the
// source and refused it, so the Volume is Failed and held, as for the other
// source failures.
func FailedReason(vol *storagev1alpha1.Volume, info *volumeruntimev1alpha1.VolumeInfo) string {
	switch {
	case info.GetReason() == eristatus.ReasonSourceTooLarge:
		return storagev1alpha1.ReasonSourceTooLarge
	case info.GetReason() == eristatus.ReasonSourceInvalid:
		return storagev1alpha1.ReasonSourceRejected
	case vol.Spec.Source != nil:
		return storagev1alpha1.ReasonSourcePullFailed
	default:
		return storagev1alpha1.ReasonInvalid
	}
}

// FailedForSource reports whether vol is Failed for its source: Ready's
// reason is SourceTooLarge, SourceRejected or SourcePullFailed, at any
// generation. The backend's FAILED is final, so such a Volume never goes
// back to Provisioning: a pass after its spec changed (e.g. it was grown)
// keeps it Failed unless the backend answers otherwise.
func FailedForSource(vol *storagev1alpha1.Volume) bool {
	c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady)
	return vol.Status.Phase == storagev1alpha1.VolumePhaseFailed && c != nil && sourceReason(c.Reason)
}

// sourceReason reports whether reason is one a Volume is Failed with for
// its source.
func sourceReason(reason string) bool {
	switch reason {
	case storagev1alpha1.ReasonSourceTooLarge, storagev1alpha1.ReasonSourceRejected, storagev1alpha1.ReasonSourcePullFailed:
		return true
	default:
		return false
	}
}

// MustBeRecreated is Ready's message on a Volume Failed for its source
// whose later call failed with err: e.g. the backend's size CONFLICT after
// the Volume was grown, as a volume's size identity is its first
// CreateVolume's.
func MustBeRecreated(err error) string {
	return fmt.Sprintf("the volume failed for its source, and must be re-created (deleted and created again) to change it: %v", err)
}
