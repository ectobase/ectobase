// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// HostSpec is what a host offers to instances.
type HostSpec struct {
	// Resources are the cpu and memory the host offers, configured on its computelet.
	Resources corev1.ResourceList `json:"resources"`
	// Drain, set by the operator, binds nothing new to the host and asks the
	// instances bound to it to migrate away.
	// +optional
	Drain bool `json:"drain,omitempty"`
}

// HostStatus is reported by the host's computelet (Ready, addresses) and the hostwatch (Lost, Drained).
type HostStatus struct {
	// Addresses are the host's storage-network (underlay) addresses, each a
	// plain IP, never a CIDR, written by its computelet on every heartbeat: its
	// configured storage addresses, or else its global unicast addresses.
	// A lost host is fenced at them (Fence spec.hostAddresses), so a client
	// of the shared backends on it that comes back is cut off as a whole.
	// +optional
	// +listType=atomic
	Addresses []string `json:"addresses,omitempty"`
	// NetworkPlugins are the network plugins the host has, written by its
	// computelet: one per socket that passed its check, but none whose name
	// two sockets report.
	// +optional
	// +listType=map
	// +listMapKey=name
	NetworkPlugins []NetworkPlugin `json:"networkPlugins,omitempty"`
	// LostAt is when the hostwatch last declared the host Lost, by its clock.
	// It outlives the Lost condition: the host scheduler binds nothing to the
	// host until LostAt plus the lost-host quarantine (the cell's
	// CellConfiguration spec.lostHostQuarantine), even once an operator
	// cleared Lost and the host is Ready again. A storage backend may still
	// blocklist the lost host's addresses until then, and fencing does not
	// lift that.
	// +optional
	LostAt *metav1.Time `json:"lostAt,omitempty"`
	// QuarantineUntil is the end of the host's quarantine as the hostwatch
	// stamped it when it last declared the host Lost, by its clock: LostAt
	// plus the quarantine then in force, never earlier than a stamp before.
	// The host stays in quarantine until the later of QuarantineUntil and
	// LostAt plus the quarantine now in force, so a cell admin shortening
	// the quarantine never shortens the protection of a host already in it,
	// and lengthening it extends that protection. Only the hostwatch writes
	// it.
	// +optional
	QuarantineUntil *metav1.Time `json:"quarantineUntil,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Host is one host of a pool, registered by its computelet. Its
// runtime.ectobase.dev/pool label names the pool; its other labels are topology.
type Host struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   HostSpec   `json:"spec,omitempty"`
	Status HostStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostList is a list of Host objects.
type HostList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Host `json:"items"`
}

// NetworkPlugin is a network plugin a host has, as its computelet found it
// on one of its --network-plugin-endpoint sockets.
type NetworkPlugin struct {
	// Name is the plugin name, the socket's Identity provider.
	Name string `json:"name"`
	// Attributes are the plugin's typed attributes, which classes select by.
	// +optional
	Attributes map[string]NetworkPluginAttribute `json:"attributes,omitempty"`
	// DeviceKinds are the kinds the host realizes through the plugin: those
	// it advertises that the host's MachineRuntime consumes.
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
	// Capacity is how many NICs the plugin takes on the host; 0 is
	// unlimited.
	// +optional
	Capacity int64 `json:"capacity,omitempty"`
}
