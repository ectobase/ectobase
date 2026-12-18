// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumePoolSpec is empty; a pool's labels are its topology.
type VolumePoolSpec struct{}

// VolumePoolStatus is reported by the pool's volumeprovider.
type VolumePoolStatus struct {
	// Classes are the VolumeClasses the pool serves.
	Classes []VolumePoolClassStatus
	// Capacity is the pool's capacity in bytes.
	Capacity VolumePoolCapacity
	// ReachableFrom selects, over MachinePool labels, the pools from which
	// the pool's volumes can be attached.
	ReachableFrom *metav1.LabelSelector
	// Capabilities are what the pool's backend does beyond provisioning:
	// oci-disk when it imports Volumes from OCI disk artifacts.
	Capabilities []string
	Conditions   []metav1.Condition
}

// VolumePoolClassStatus is one class the pool serves.
type VolumePoolClassStatus struct {
	Name string
}

// VolumePoolCapacity is a pool's capacity in bytes.
type VolumePoolCapacity struct {
	// Total is the configured capacity.
	Total resource.Quantity
	// Allocated is the sum of the sizes of the Volumes the pool accounts for:
	// those placed on it that have not failed.
	Allocated resource.Quantity
	// Available is Total minus Allocated, and never negative.
	Available resource.Quantity
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumePool is a storage backend that Volumes can be placed on.
type VolumePool struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   VolumePoolSpec
	Status VolumePoolStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumePoolList is a list of VolumePool objects.
type VolumePoolList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []VolumePool
}
