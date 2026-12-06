// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package applyutil

import (
	"errors"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// IsGone reports whether an apply guarded by a UID failed because its object
// is gone. The apiserver answers such an apply:
//   - 409 Conflict, "uid mismatch", when no object of the name exists: the
//     apply would create one, and the UID precondition refuses that
//   - 422 Invalid on metadata.uid alone ("field is immutable"), when the
//     object was re-created under the name with another UID
//   - 404 NotFound, which a delete racing the apply may still produce
//
// Any other conflict (a stale resourceVersion, a field manager conflict)
// or invalid field is not a gone object.
func IsGone(err error) bool {
	switch {
	case apierrors.IsNotFound(err):
		return true
	case apierrors.IsConflict(err):
		return strings.Contains(err.Error(), "uid mismatch")
	case apierrors.IsInvalid(err):
		var status apierrors.APIStatus
		if !errors.As(err, &status) || status.Status().Details == nil {
			return false
		}
		causes := status.Status().Details.Causes
		return len(causes) == 1 && causes[0].Field == "metadata.uid"
	default:
		return false
	}
}

// IgnoreGone returns nil for an error IsGone reports, and err otherwise.
func IgnoreGone(err error) error {
	if IsGone(err) {
		return nil
	}
	return err
}
