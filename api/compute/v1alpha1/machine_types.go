// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Power string

const (
	PowerOn  Power = "On"
	PowerOff Power = "Off"
)

type MachineSpec struct {
	Power Power `json:"power,omitempty" protobuf:"bytes,1,opt,name=power,casttype=Power"`
}

type MachineState string

const (
	MachineStatePending MachineState = "Pending"
	MachineStateRunning MachineState = "Running"
)

type MachineStatus struct {
	State MachineState `json:"state,omitempty" protobuf:"bytes,1,opt,name=state,casttype=MachineState"`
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
