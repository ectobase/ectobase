// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Power is the desired power state of a Machine.
type Power string

const (
	PowerOn  Power = "On"
	PowerOff Power = "Off"
)

type MachineSpec struct {
	// Power is the desired power state.
	Power Power
	// MachineClassRef names the MachineClass, which sets the Machine's resources.
	MachineClassRef LocalObjectReference
	// MachinePoolSelector restricts the pools the Machine may be placed on.
	MachinePoolSelector *metav1.LabelSelector
	// Interfaces are the network interfaces; each is realized by a NetworkAttachment.
	Interfaces []MachineInterface
	// Volumes are the disks; each volumeRef names a Volume in the Machine's namespace, attached through a VolumeAttachment.
	// The first entry is the boot volume: it is booted from, and it may not be removed, replaced or moved, nor its source changed.
	// Later entries may be added or removed; a removed one is hot-unplugged from a running machine.
	Volumes []MachineVolume
}

// MachineInterface is one network interface of a Machine.
type MachineInterface struct {
	Name       string
	Attachment NetworkAttachmentSource
}

// NetworkAttachmentSource selects the network provider and what it attaches.
// Core copies it verbatim into the NetworkAttachment and never interprets
// Ref or Parameters.
type NetworkAttachmentSource struct {
	// ClassName names the NetworkAttachmentClass, which selects the provider.
	ClassName string
	// Ref points at a user-owned provider object in the Machine's namespace.
	Ref *TypedObjectReference
	// Parameters is opaque provider input for ephemeral attachments.
	Parameters *runtime.RawExtension
}

// TypedObjectReference references an object of any group in the same namespace.
type TypedObjectReference struct {
	APIGroup string
	Kind     string
	Name     string
}

// MachineVolume is one disk of a Machine. Exactly one source is set.
type MachineVolume struct {
	Name      string
	VolumeRef *LocalObjectReference
	EmptyDisk *EmptyDiskSource
}

// LocalObjectReference references an object by name in the same namespace.
type LocalObjectReference struct {
	Name string
}

// EmptyDiskSource is host-local scratch space that lives as long as the instance.
type EmptyDiskSource struct {
	Size *resource.Quantity
}

type MachineState string

const (
	MachineStatePending    MachineState = "Pending"
	MachineStateRunning    MachineState = "Running"
	MachineStateStopped    MachineState = "Stopped"
	MachineStateTerminated MachineState = "Terminated"
)

type MachineStatus struct {
	// State is the observed lifecycle state.
	State MachineState
	// Host is the host the current instance runs on.
	Host string
	// Epoch is the current realization epoch; 0 means not yet expanded.
	Epoch int64
	// Conditions holds VolumesReady, written by the instance controller, and
	// Recovery, written by the lifecycle controller while it recovers the
	// Machine from a lost host or pool or on the recover annotation.
	Conditions []metav1.Condition
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Machine is a user's request for a virtual machine.
type Machine struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   MachineSpec
	Status MachineStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineList is a list of Machine objects.
type MachineList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []Machine
}
