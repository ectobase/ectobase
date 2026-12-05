// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumeAttachmentSpec is a grant of access to one volume for one instance.
type VolumeAttachmentSpec struct {
	VolumeRef    LocalObjectReference
	InstanceName string
	Volume       string
	PoolRef      *LocalObjectReference
	Epoch        int64
	Mode         GrantMode
}

// VolumeAttachmentStatus is filled by the storage provider in later slices.
type VolumeAttachmentStatus struct{}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeAttachment grants an instance access to a volume.
type VolumeAttachment struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   VolumeAttachmentSpec
	Status VolumeAttachmentStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeAttachmentList is a list of VolumeAttachment objects.
type VolumeAttachmentList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []VolumeAttachment
}
