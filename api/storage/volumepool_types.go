// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// VolumePoolSpec is the operator's registration of the pool; a pool's
// labels are its topology.
type VolumePoolSpec struct {
	// IdentityRef registers the pool's provider: the ServiceAccount
	// ectobase-providers/<name> of UID uid, the one identity central admits
	// as the pool's provider (its status, its Fence entries, its reports and
	// its Volumes' integrity condition). Unset, no identity is the pool's
	// provider. Set by an operator; changing it replaces the provider's
	// identity, and the old one is refused from then on.
	IdentityRef *ProviderIdentityReference
	// HostReadiness Required makes the pool's per-host readiness a
	// placement requirement in every cell it applies to, from then on: a
	// report missing, stale or unhealthy blocks a placement needing the pool,
	// whatever the provider answers or fails to answer. Unset, its reports
	// do not take part in placement (a provider without AssessHosts). Set by
	// an operator, never derived from a live call.
	HostReadiness HostReadinessPolicy
}

// HostReadinessPolicy is whether a provider's per-host readiness is a
// placement requirement.
type HostReadinessPolicy string

// HostReadinessRequired: the provider's readiness reports gate placement.
const HostReadinessRequired HostReadinessPolicy = "Required"

// ProviderIdentityReference names a provider's identity: a ServiceAccount
// of the providers' namespace, by name and UID, so a ServiceAccount
// recreated under the name is another identity.
type ProviderIdentityReference struct {
	Name string
	UID  types.UID
}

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
