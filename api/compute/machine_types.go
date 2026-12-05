// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
}

type MachineState string

const (
	MachineStatePending MachineState = "Pending"
	MachineStateRunning MachineState = "Running"
)

type MachineStatus struct {
	// State is the observed lifecycle state.
	State MachineState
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
