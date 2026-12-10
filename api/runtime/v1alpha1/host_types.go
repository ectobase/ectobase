// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// HostSpec is what a host offers to instances.
type HostSpec struct {
	// Resources are the cpu and memory the host offers, configured on its poollet.
	Resources corev1.ResourceList `json:"resources"`
	// Drain, set by the operator, binds nothing new to the host and asks the
	// instances bound to it to migrate away.
	// +optional
	Drain bool `json:"drain,omitempty"`
}

// HostStatus is reported by the host's poollet (Ready, addresses) and the hostwatch (Lost, Drained).
type HostStatus struct {
	// Addresses are the host's storage-network (underlay) addresses, each a
	// plain IP, never a CIDR, written by its poollet on every heartbeat: its
	// configured storage addresses, or else its global unicast addresses.
	// A lost host is fenced at them (Fence spec.hostAddresses), so a client
	// of the shared backends on it that comes back is cut off as a whole.
	// +optional
	// +listType=atomic
	Addresses []string `json:"addresses,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Host is one host of a pool, registered by its poollet. Its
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
