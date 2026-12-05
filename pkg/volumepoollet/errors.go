// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/pkg/poollet"
)

// The volumepoollet maps ERI errors as the poollet does (poollet.Classify):
//   - transient errors requeue with backoff
//   - STALE_EPOCH and FENCED supersede a grant
//   - CONFLICT and MODE_CONFLICT are retried after the resync interval
//   - InvalidArgument, UNSUPPORTED and unbuildable requests (poollet.ErrInvalid)
//     are held until the object's generation changes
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
func VolumeReason(o poollet.Outcome) string {
	switch o {
	case poollet.Conflict:
		return storagev1alpha1.ReasonConflict
	case poollet.Invalid:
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
