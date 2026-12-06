// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachinePoolSpec is empty for now; topology is expressed through the pool's labels.
type MachinePoolSpec struct{}

// MachinePoolStatus is reported by the pool, and by the lifecycle controller.
type MachinePoolStatus struct {
	// Classes reports the pool's capacity per machine class.
	Classes []MachinePoolClassStatus
	// Conditions holds Lost, written by the lifecycle controller.
	Conditions []metav1.Condition
}

// MachinePoolClassStatus is the pool's capacity for one machine class.
type MachinePoolClassStatus struct {
	// Name is the MachineClass name.
	Name string
	// Allocatable is how many more instances of the class the pool can place,
	// computed by the pool against its hosts.
	Allocatable int64
	// Allocated is how many instances of the class the pool has already
	// accounted for in Allocatable.
	Allocated int64
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachinePool is a set of hosts that Machines can be placed on.
type MachinePool struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   MachinePoolSpec
	Status MachinePoolStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachinePoolList is a list of MachinePool objects.
type MachinePoolList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []MachinePool
}
