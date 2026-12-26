// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// The volumeprovider maps ERI errors as the computelet does (computelet.Classify):
//   - transient errors requeue with backoff
//   - STALE_EPOCH and FENCED supersede a grant
//   - CONFLICT and MODE_CONFLICT are retried after the resync interval
//   - InvalidArgument, UNSUPPORTED and unbuildable requests (computelet.ErrInvalid)
//     are held until the object's generation changes, but a sourced
//     CreateVolume's UNSUPPORTED is the volume scheduler's backstop
//     (SourceInvalid, retried; see provision)
//
// IN_USE and the Volume reasons are specific to volumes.

// InUse reports whether err is the ERI's IN_USE: a DeleteVolume of a volume
// that is still published. The delete is retried after the resync interval.
func InUse(err error) bool {
	return eristatus.Reason(err) == eristatus.ReasonInUse
}

// VolumeReason is the Volume Ready reason a failed volume call's outcome
// sets, or "" when the call is retried with backoff and conditions stay as
// they are. A volume call is never superseded: Volumes have no epoch, only
// their publications do, so a Superseded outcome counts as transient.
func VolumeReason(o computelet.Outcome) string {
	switch o {
	case computelet.Conflict:
		return storagev1alpha1.ReasonConflict
	case computelet.Invalid:
		return storagev1alpha1.ReasonInvalid
	default:
		return ""
	}
}

// FailedPhase is a Volume's phase after an Invalid outcome of a call made in
// phase. An Available volume keeps serving at its old size when an
// expansion fails, so it stays Available; any other is Failed.
func FailedPhase(phase storagev1alpha1.VolumePhase) storagev1alpha1.VolumePhase {
	if phase == storagev1alpha1.VolumePhaseAvailable {
		return storagev1alpha1.VolumePhaseAvailable
	}
	return storagev1alpha1.VolumePhaseFailed
}

// ReasonVolumeLost is the Ready reason of a Volume, and of its grants, whose
// backend answered NotFound to Delegate, Publish or ExpandVolume: the volume it created
// is gone. Both are retried after the resync interval, and turn Ready again
// once the backend has the volume back.
const ReasonVolumeLost = "VolumeLost"

// VolumeLost reports whether err, from Delegate, Publish or ExpandVolume, says the
// backend no longer has the volume.
func VolumeLost(err error) bool {
	return status.Code(err) == codes.NotFound
}

// FailureReason is the Volume Ready reason a failed volume call sets, or ""
// when it is retried with backoff and conditions stay as they are:
// VolumeReason of its outcome, but SourceTooLarge for a source larger than
// the volume (an Invalid outcome, so the Volume is Failed and held).
func FailureReason(err error) string {
	if eristatus.Reason(err) == eristatus.ReasonSourceTooLarge {
		return storagev1alpha1.ReasonSourceTooLarge
	}
	return VolumeReason(computelet.Classify(err))
}
