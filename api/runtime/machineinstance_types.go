// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachineInstanceSpec is the realization of one Machine at one epoch.
type MachineInstanceSpec struct {
	MachineRef MachineReference
	Epoch      int64
	Role       Role
	// PoolRef is the pool the scheduler placed the instance on.
	PoolRef    *LocalObjectReference
	Interfaces []InstanceInterface
	Volumes    []InstanceVolume
}

// InstanceInterface links an interface to its NetworkAttachment.
type InstanceInterface struct {
	Name           string
	AttachmentName string
}

// InstanceVolume links a volume to its VolumeAttachment, or describes host-local scratch.
type InstanceVolume struct {
	Name           string
	AttachmentName string
	EmptyDisk      *EmptyDiskSource
}

// MachineInstanceStatus is filled by the slices that realize instances.
type MachineInstanceStatus struct{}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstance is the realization of one Machine at one epoch on one pool.
type MachineInstance struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   MachineInstanceSpec
	Status MachineInstanceStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstanceList is a list of MachineInstance objects.
type MachineInstanceList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []MachineInstance
}
