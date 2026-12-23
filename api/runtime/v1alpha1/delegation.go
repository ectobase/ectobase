// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import runtimeapi "github.com/ectobase/ectobase/api/runtime"

const (
	// DelegatedEpochs is the length of every delegated range: an assignment
	// at epoch N gives its cell N+1 to N+DelegatedEpochs, and each of its
	// grants as many of its own subject's epochs.
	DelegatedEpochs = runtimeapi.DelegatedEpochs
	// DelegatedEpochsLow is the offset into a range from which it runs low
	// (ReasonLocalEpochsLow).
	DelegatedEpochsLow = runtimeapi.DelegatedEpochsLow
	// MaxDelegatedMachineEpoch is the highest epoch a range of a Machine and
	// its network subjects may end at, and MaxDelegatedVolumeEpoch a
	// Volume's.
	MaxDelegatedMachineEpoch = runtimeapi.MaxDelegatedMachineEpoch
	MaxDelegatedVolumeEpoch  = runtimeapi.MaxDelegatedVolumeEpoch
)

// DelegatedRangeEnd is the last epoch of the range delegated after base, or
// an error if it would end above limit (MaxDelegatedMachineEpoch,
// MaxDelegatedVolumeEpoch): the Machine is then not delegated.
func DelegatedRangeEnd(base, limit int64) (int64, error) {
	return runtimeapi.DelegatedRangeEnd(base, limit)
}

// Executes reports whether an instance of role r runs its Machine on a host:
// every role but Assignment.
func (r Role) Executes() bool { return r != RoleAssignment }

// BackendAttachmentID is a's attachment_id in every ERI call
// (runtimeapi.BackendAttachmentID).
func (a *VolumeAttachment) BackendAttachmentID() string {
	return runtimeapi.BackendAttachmentID(a.Labels, a.UID, (*runtimeapi.GrantAssignmentReference)(a.Spec.AssignmentRef), a.Spec.Epoch)
}

// BackendAttachmentID is a's attachment_id in every ERI call
// (runtimeapi.BackendAttachmentID).
func (a *NetworkAttachment) BackendAttachmentID() string {
	return runtimeapi.BackendAttachmentID(a.Labels, a.UID, (*runtimeapi.GrantAssignmentReference)(a.Spec.AssignmentRef), a.Spec.Epoch)
}
