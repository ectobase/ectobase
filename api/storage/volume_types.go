// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// VolumeSpec is a user's request for a volume.
type VolumeSpec struct {
	// VolumeClassRef names the VolumeClass. Immutable.
	VolumeClassRef LocalObjectReference
	// Size is the requested size. It may only grow, and only when the class
	// allows expansion.
	Size resource.Quantity
	// VolumePoolSelector restricts the VolumePools the Volume may be placed on.
	VolumePoolSelector *metav1.LabelSelector
	// AccessMode is SingleWriter, the only mode, when empty. Immutable.
	AccessMode AccessMode
	// Source populates the volume when it is created: its content is
	// imported from an OCI disk artifact. It can be neither added nor
	// removed once the Volume exists, and its image reference is immutable;
	// its pull Secret may change.
	Source *VolumeSource
}

// VolumeStatus has three writers, on disjoint fields: the volume scheduler
// (volumePoolRef, Scheduled), the volumeprovider (phase, capacity, handle,
// Ready) and the instance controller (holder, attachmentEpoch).
type VolumeStatus struct {
	// VolumePoolRef is the pool the volume scheduler placed the Volume on. Sticky.
	VolumePoolRef *LocalObjectReference
	// Phase is the Volume's progress; empty means Pending.
	Phase VolumePhase
	// Capacity is the Volume's size. While the Volume is Provisioning, it is
	// the size the volume is being created with (the volumeprovider's
	// CreationSize); once it is Available, the size the backend reports.
	Capacity *resource.Quantity
	// Handle is the backend's id of the volume.
	Handle string
	// Holder is the Machine that has the Volume; empty while none does. No other
	// Machine takes epochs of it, or has an attachment made. It is set together with
	// new epochs, and never replaced: it is cleared once the Machine does not want the
	// Volume any more and the Machine's attachments are gone.
	Holder *VolumeHolder
	// AttachmentEpoch is the epoch of the last VolumeAttachment allocated for
	// the Volume: a monotonic counter (ERI spec §7.2).
	AttachmentEpoch int64
	Conditions      []metav1.Condition
}

// VolumeHolder names a Machine in the Volume's namespace.
type VolumeHolder struct {
	Name string
	UID  types.UID
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Volume is a user's request for a volume, written by at most one Machine.
type Volume struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   VolumeSpec
	Status VolumeStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeList is a list of Volume objects.
type VolumeList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []Volume
}

// VolumeSource populates a Volume when it is created. Image is its only kind.
type VolumeSource struct {
	// Image imports an OCI disk artifact (docs/oci-disk-artifact.md).
	Image *OCIImageSource
}

// OCIImageSource names an OCI disk artifact and how to pull it.
type OCIImageSource struct {
	// Reference is the artifact's OCI reference, with a tag, a digest or both.
	// Immutable, compared as spelled: an equivalent spelling (ubuntu:24.04
	// for docker.io/library/ubuntu:24.04) is a change, and refused.
	Reference string
	// PullSecretRef names a kubernetes.io/dockerconfigjson Secret in the
	// Volume's namespace holding the registry's credentials. Mutable, so a
	// mistyped name can be fixed: the Secret is read at each attempt to start
	// the import. An import the backend already failed stays Failed.
	PullSecretRef *LocalObjectReference
}
