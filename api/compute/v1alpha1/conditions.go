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
	// ConditionNetworkReady reports, while it is False, that an interface of
	// the Machine's current epoch has no usable network grant; it is absent
	// otherwise. Its reasons, the first that holds wins: ClassNotFound,
	// NoProvider, BindingConflict.
	ConditionNetworkReady = "NetworkReady"
	// ReasonClassNotFound: an interface has no grant to copy (its first, or
	// its class changed) and its NetworkAttachmentClass does not exist. No
	// grant of the epoch is created or changed until the class exists.
	ReasonClassNotFound = "ClassNotFound"
	// ReasonBindingConflict: the network backend refused a grant's binding:
	// its attachment is committed with another node or mac.
	ReasonBindingConflict = "BindingConflict"
	// ReasonNoProvider: a network grant of the Machine's current epoch has
	// no networkprovider serving its plugin.
	ReasonNoProvider = "NoProvider"
)
