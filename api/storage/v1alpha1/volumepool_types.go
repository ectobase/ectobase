// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumePoolSpec is empty; a pool's labels are its topology.
type VolumePoolSpec struct{}

// VolumePoolStatus is reported by the pool's volumeprovider, which writes it
// whole.
type VolumePoolStatus struct {
	// Classes are the VolumeClasses the pool serves.
	// +optional
	// +listType=map
	// +listMapKey=name
	Classes []VolumePoolClassStatus `json:"classes,omitempty"`
	// Capacity is the pool's capacity in bytes.
	// +optional
	Capacity VolumePoolCapacity `json:"capacity,omitempty"`
	// ReachableFrom selects, over MachinePool labels, the pools from which
	// the pool's volumes can be attached.
	// +optional
	ReachableFrom *metav1.LabelSelector `json:"reachableFrom,omitempty"`
	// Capabilities are what the pool's backend does beyond provisioning, as
	// its VolumeRuntime advertises it: oci-disk (VolumePoolCapabilityOCIDisk)
	// when it imports Volumes from OCI disk artifacts. The volume scheduler
	// places a Volume only on a pool with every capability it needs.
	// +optional
	// +listType=set
	Capabilities []string `json:"capabilities,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// VolumePoolClassStatus is one class the pool serves.
type VolumePoolClassStatus struct {
	Name string `json:"name"`
}

// VolumePoolCapacity is a pool's capacity in bytes.
type VolumePoolCapacity struct {
	// Total is the configured capacity.
	Total resource.Quantity `json:"total"`
	// Allocated is the sum of the sizes of the Volumes the pool accounts for:
	// those placed on it that have not failed.
	Allocated resource.Quantity `json:"allocated"`
	// Available is Total minus Allocated, and never negative.
	Available resource.Quantity `json:"available"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumePool is a storage backend that Volumes can be placed on.
type VolumePool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   VolumePoolSpec   `json:"spec,omitempty"`
	Status VolumePoolStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumePoolList is a list of VolumePool objects.
type VolumePoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []VolumePool `json:"items"`
}
