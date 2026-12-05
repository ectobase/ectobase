// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// ConditionVolumesReady reports whether every volumeRef volume of the
	// Machine has its VolumeAttachment at the current epoch.
	ConditionVolumesReady = "VolumesReady"
	// ReasonVolumesReady: every volume has its attachment.
	ReasonVolumesReady = "VolumesReady"
	// ReasonVolumeNotFound: a Volume the Machine names does not exist, or is being deleted.
	ReasonVolumeNotFound = "VolumeNotFound"
	// ReasonVolumeInUse: another Machine holds a Volume the Machine names.
	ReasonVolumeInUse = "VolumeInUse"
	// ReasonVolumeReleasing: an earlier attachment under the same name is
	// still being released.
	ReasonVolumeReleasing = "VolumeReleasing"
)
