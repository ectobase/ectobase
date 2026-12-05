// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// LabelVolumePool carries the VolumePool a Volume is placed on, on the
	// Volume (volume scheduler) and on its VolumeAttachments (instance
	// controller). Volumepoollets select by it.
	LabelVolumePool = "storage.ectobase.dev/volume-pool"
	// LabelVolumeUID, on a VolumeAttachment, carries the UID of the Volume it
	// grants: the ERI volume_id.
	LabelVolumeUID = "storage.ectobase.dev/volume-uid"
)

// FinalizerVolumePoollet holds a Volume until its volumepoollet deleted it on
// the backend, and a VolumeAttachment until it was unpublished.
const FinalizerVolumePoollet = "storage.ectobase.dev/volumepoollet"
