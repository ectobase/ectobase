// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// VolumeSpec is a user's request for a volume.
type VolumeSpec struct {
	// VolumeClassRef names the VolumeClass. Immutable.
	VolumeClassRef LocalObjectReference `json:"volumeClassRef"`
	// Size is the requested size. It may only grow, and only when the class
	// allows expansion.
	Size resource.Quantity `json:"size"`
	// VolumePoolSelector restricts the VolumePools the Volume may be placed on.
	// +optional
	VolumePoolSelector *metav1.LabelSelector `json:"volumePoolSelector,omitempty"`
	// AccessMode is SingleWriter, the only mode, when empty. Immutable.
	// +optional
	AccessMode AccessMode `json:"accessMode,omitempty"`
	// Source populates the volume when it is created: its content is
	// imported from an OCI disk artifact. It can be neither added nor
	// removed once the Volume exists, and its image reference is immutable;
	// its pull Secret may change. While the import runs, the Volume is
	// Provisioning with Ready=False/Importing.
	// +optional
	Source *VolumeSource `json:"source,omitempty"`
}

// VolumeStatus has three writers, on disjoint fields: the volume scheduler
// (volumePoolRef, Scheduled), the volumeprovider (phase, capacity, handle,
// Ready) and the instance controller (holder, attachmentEpoch).
type VolumeStatus struct {
	// VolumePoolRef is the pool the volume scheduler placed the Volume on. Sticky.
	// +optional
	VolumePoolRef *LocalObjectReference `json:"volumePoolRef,omitempty"`
	// Phase is the Volume's progress; empty means Pending.
	// +optional
	Phase VolumePhase `json:"phase,omitempty"`
	// Capacity is the Volume's size. While the Volume is Provisioning, it is
	// the size the volume is being created with (the volumeprovider's
	// CreationSize); once it is Available, the size the backend reports.
	// +optional
	Capacity *resource.Quantity `json:"capacity,omitempty"`
	// Handle is the backend's id of the volume.
	// +optional
	Handle string `json:"handle,omitempty"`
	// Holder is the Machine that has the Volume; empty while none does. No other
	// Machine takes epochs of it, or has an attachment made. It is set together with
	// new epochs, and never replaced: it is cleared once the Machine does not want the
	// Volume any more and the Machine's attachments are gone.
	// +optional
	Holder *VolumeHolder `json:"holder,omitempty"`
	// AttachmentEpoch is the epoch of the last VolumeAttachment allocated for
	// the Volume: a monotonic counter (ERI spec §7.2).
	// +optional
	AttachmentEpoch int64 `json:"attachmentEpoch,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// VolumeHolder names a Machine in the Volume's namespace.
type VolumeHolder struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Volume is a user's request for a volume, written by at most one Machine.
type Volume struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   VolumeSpec   `json:"spec,omitempty"`
	Status VolumeStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeList is a list of Volume objects.
type VolumeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Volume `json:"items"`
}

// VolumeSource populates a Volume when it is created. Image is its only kind.
type VolumeSource struct {
	// Image imports an OCI disk artifact (docs/oci-disk-artifact.md in the
	// core repo). Only a VolumePool with the oci-disk capability takes it.
	// +optional
	Image *OCIImageSource `json:"image,omitempty"`
}

// OCIImageSource names an OCI disk artifact and how to pull it.
type OCIImageSource struct {
	// Reference is the artifact's OCI reference, with a tag, a digest or
	// both, e.g. registry.example.com/disks/ubuntu:24.04. A short name is on
	// docker.io, as Docker normalizes it. Immutable, compared as spelled:
	// an equivalent spelling (ubuntu:24.04 for
	// docker.io/library/ubuntu:24.04) is a change, and refused.
	Reference string `json:"reference"`
	// PullSecretRef names a kubernetes.io/dockerconfigjson Secret in the
	// Volume's namespace holding the registry's credentials. Without one,
	// or without an entry for the reference's registry in it, the artifact
	// is pulled anonymously. Mutable, so a mistyped name can be fixed: the
	// Secret is read at each attempt to start the import. An import the
	// backend already failed stays Failed.
	// +optional
	PullSecretRef *LocalObjectReference `json:"pullSecretRef,omitempty"`
}
