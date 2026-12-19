// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachinePoolSpec: topology is expressed through the pool's labels.
type MachinePoolSpec struct {
	// CellRef is the ComputeCell the pool is designated to, by name and
	// UID; set once. The cell's spec.pool names the pool back.
	// Rebinding a pool to another cell means deleting and recreating the
	// pool (and the cell, whose spec.pool is immutable too).
	// +optional
	CellRef *CellReference `json:"cellRef,omitempty"`
}

// MachinePoolStatus is reported by the pool, and by the lifecycle controller.
type MachinePoolStatus struct {
	// Classes reports the pool's capacity per machine class.
	// +optional
	// +listType=map
	// +listMapKey=name
	Classes []MachinePoolClassStatus `json:"classes,omitempty"`
	// NetworkProfiles are the combinations of network plugins the pool's
	// live hosts have, deduplicated, written by its broker's capacity
	// reporter: the central scheduler places a Machine only on a pool one
	// of whose profiles realizes every NIC. Capacity is left out.
	// +optional
	// +listType=atomic
	NetworkProfiles []MachinePoolNetworkProfile `json:"networkProfiles,omitempty"`
	// Conditions holds Lost, written by the lifecycle controller. Only an
	// operator clears it.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// MachinePoolClassStatus is the pool's capacity for one machine class.
type MachinePoolClassStatus struct {
	// Name is the MachineClass name.
	Name string `json:"name"`
	// Allocatable is how many more instances of the class the pool can place,
	// computed by the pool against its hosts.
	Allocatable int64 `json:"allocatable"`
	// Allocated is how many instances of the class the pool has already
	// accounted for in Allocatable.
	Allocated int64 `json:"allocated"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachinePool is a set of hosts that Machines can be placed on.
type MachinePool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MachinePoolSpec   `json:"spec,omitempty"`
	Status MachinePoolStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachinePoolList is a list of MachinePool objects.
type MachinePoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []MachinePool `json:"items"`
}

// MachinePoolNetworkProfile is the network plugins some live host of a
// pool has.
type MachinePoolNetworkProfile struct {
	// +listType=map
	// +listMapKey=name
	Plugins []MachinePoolNetworkPlugin `json:"plugins"`
}

// MachinePoolNetworkPlugin is one network plugin of a profile: a host's
// NetworkPlugin without its capacity.
type MachinePoolNetworkPlugin struct {
	Name string `json:"name"`
	// +optional
	Attributes map[string]NetworkPluginAttribute `json:"attributes,omitempty"`
	// DeviceKinds are the kinds the hosts realize through the plugin.
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
}

// DeviceKind is a kind of network device: TAP, VHOST_USER, VF, VDPA or
// MACVTAP.
type DeviceKind string

// NetworkPluginAttribute is one typed attribute: exactly one field is set.
// +structType=atomic
type NetworkPluginAttribute struct {
	// +optional
	String *string `json:"string,omitempty"`
	// +optional
	Int *int64 `json:"int,omitempty"`
	// +optional
	Bool *bool `json:"bool,omitempty"`
	// +optional
	Version *string `json:"version,omitempty"`
}
