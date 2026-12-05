// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachineInstanceSpec is the realization of one Machine at one epoch.
type MachineInstanceSpec struct {
	MachineRef MachineReference `json:"machineRef"`
	Epoch      int64            `json:"epoch"`
	Role       Role             `json:"role"`
	// PoolRef is the pool the scheduler placed the instance on.
	// +optional
	PoolRef *LocalObjectReference `json:"poolRef,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []InstanceInterface `json:"interfaces,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []InstanceVolume `json:"volumes,omitempty"`
}

// InstanceInterface links an interface to its NetworkAttachment.
type InstanceInterface struct {
	Name           string `json:"name"`
	AttachmentName string `json:"attachmentName"`
}

// InstanceVolume links a volume to its VolumeAttachment, or describes host-local scratch.
type InstanceVolume struct {
	Name string `json:"name"`
	// +optional
	AttachmentName string `json:"attachmentName,omitempty"`
	// +optional
	EmptyDisk *EmptyDiskSource `json:"emptyDisk,omitempty"`
}

// MachineInstanceStatus is filled by the slices that realize instances.
type MachineInstanceStatus struct{}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstance is the realization of one Machine at one epoch on one pool.
type MachineInstance struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MachineInstanceSpec   `json:"spec,omitempty"`
	Status MachineInstanceStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstanceList is a list of MachineInstance objects.
type MachineInstanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []MachineInstance `json:"items"`
}
