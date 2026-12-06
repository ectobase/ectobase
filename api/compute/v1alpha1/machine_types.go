// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type Power string

const (
	PowerOn  Power = "On"
	PowerOff Power = "Off"
)

type MachineSpec struct {
	// +optional
	Power Power `json:"power,omitempty" protobuf:"bytes,1,opt,name=power,casttype=Power"`
	// MachineClassRef names the MachineClass, which sets the Machine's resources.
	MachineClassRef LocalObjectReference `json:"machineClassRef"`
	// MachinePoolSelector restricts the pools the Machine may be placed on.
	// +optional
	MachinePoolSelector *metav1.LabelSelector `json:"machinePoolSelector,omitempty"`
	// Interfaces are the network interfaces; each is realized by a NetworkAttachment.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []MachineInterface `json:"interfaces,omitempty"`
	// Volumes are the disks; each volumeRef names a Volume in the Machine's namespace, attached through a VolumeAttachment.
	// The first entry is the boot volume: it is booted from, and it may not be removed, replaced or moved, nor its source changed.
	// Later entries may be added or removed; a removed one is hot-unplugged from a running machine.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []MachineVolume `json:"volumes,omitempty"`
}

// MachineInterface is one network interface of a Machine.
type MachineInterface struct {
	Name       string                  `json:"name"`
	Attachment NetworkAttachmentSource `json:"attachment"`
}

// NetworkAttachmentSource selects the network provider and what it attaches.
// Core copies it verbatim into the NetworkAttachment and never interprets
// Ref or Parameters.
type NetworkAttachmentSource struct {
	// ClassName names the NetworkAttachmentClass, which selects the provider.
	ClassName string `json:"className"`
	// Ref points at a user-owned provider object in the Machine's namespace.
	// +optional
	Ref *TypedObjectReference `json:"ref,omitempty"`
	// Parameters is opaque provider input for ephemeral attachments.
	// +optional
	Parameters *runtime.RawExtension `json:"parameters,omitempty"`
}

// TypedObjectReference references an object of any group in the same namespace.
type TypedObjectReference struct {
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	Kind     string `json:"kind"`
	Name     string `json:"name"`
}

// MachineVolume is one disk of a Machine. Exactly one source is set.
type MachineVolume struct {
	Name string `json:"name"`
	// +optional
	VolumeRef *LocalObjectReference `json:"volumeRef,omitempty"`
	// +optional
	EmptyDisk *EmptyDiskSource `json:"emptyDisk,omitempty"`
}

// LocalObjectReference references an object by name in the same namespace.
type LocalObjectReference struct {
	Name string `json:"name"`
}

// EmptyDiskSource is host-local scratch space that lives as long as the instance.
type EmptyDiskSource struct {
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
}

type MachineState string

const (
	MachineStatePending    MachineState = "Pending"
	MachineStateRunning    MachineState = "Running"
	MachineStateStopped    MachineState = "Stopped"
	MachineStateTerminated MachineState = "Terminated"
)

type MachineStatus struct {
	// +optional
	State MachineState `json:"state,omitempty" protobuf:"bytes,1,opt,name=state,casttype=MachineState"`
	// Host is the host the current instance runs on.
	// +optional
	Host string `json:"host,omitempty"`
	// Epoch is the current realization epoch; 0 means not yet expanded.
	// +optional
	Epoch int64 `json:"epoch,omitempty"`
	// Conditions holds VolumesReady, written by the instance controller, and
	// Recovery, written by the lifecycle controller while it recovers the
	// Machine from a lost host or pool or on the recover annotation.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Machine is a user's request for a virtual machine.
type Machine struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`

	Spec   MachineSpec   `json:"spec,omitempty" protobuf:"bytes,2,opt,name=spec"`
	Status MachineStatus `json:"status,omitempty" protobuf:"bytes,3,opt,name=status"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineList is a list of Machine objects.
type MachineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`

	Items []Machine `json:"items" protobuf:"bytes,2,rep,name=items"`
}
