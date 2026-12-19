// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// HostSpec is what a host offers to instances.
type HostSpec struct {
	// Resources are the cpu and memory the host offers, configured on its computelet.
	Resources corev1.ResourceList
	// Drain, set by the operator, binds nothing new to the host and asks the
	// instances bound to it to migrate away.
	Drain bool
}

// HostStatus is reported by the host's computelet.
type HostStatus struct {
	// Addresses are the host's storage-network addresses, each a plain IP,
	// never a CIDR, written by its computelet.
	Addresses []string
	// NetworkPlugins are the network plugins the host has, written by its
	// computelet: one per socket that passed its check, but none whose name
	// two sockets report.
	NetworkPlugins []NetworkPlugin
	// LostAt is when the hostwatch last declared the host Lost. The host
	// scheduler binds nothing to it until LostAt plus the lost-host
	// quarantine.
	LostAt *metav1.Time
	// QuarantineUntil is the quarantine's end the hostwatch stamped when it
	// last declared the host Lost; the host stays in quarantine until the
	// later of it and LostAt plus the quarantine now in force.
	QuarantineUntil *metav1.Time
	Conditions      []metav1.Condition
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Host is one host of a pool, registered by its computelet. Its
// runtime.ectobase.dev/pool label names the pool; its other labels are topology.
type Host struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   HostSpec
	Status HostStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostList is a list of Host objects.
type HostList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []Host
}

// NetworkPlugin is a network plugin a host has, as its computelet found it
// on one of its --network-plugin-endpoint sockets.
type NetworkPlugin struct {
	// Name is the plugin name, the socket's Identity provider.
	Name string
	// Attributes are the plugin's typed attributes, which classes select by.
	Attributes map[string]NetworkPluginAttribute
	// DeviceKinds are the kinds the host realizes through the plugin: those
	// it advertises that the host's MachineRuntime consumes.
	DeviceKinds []DeviceKind
	// Capacity is how many NICs the plugin takes on the host; 0 is
	// unlimited.
	Capacity int64
}
