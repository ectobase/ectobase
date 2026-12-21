// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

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
	// +optional
	IdentityRef *ProviderIdentityReference `json:"identityRef,omitempty"`
	// HostReadiness Required makes the pool's per-host readiness a
	// placement requirement in every cell it applies to, from then on: a
	// report missing, stale or unhealthy blocks a placement needing the pool,
	// whatever the provider answers or fails to answer. Unset, its reports
	// do not take part in placement (a provider without AssessHosts). Set by
	// an operator, never derived from a live call.
	// +optional
	HostReadiness HostReadinessPolicy `json:"hostReadiness,omitempty"`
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
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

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
	// ReachableFrom selects, over ComputeCell labels, the cells from which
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
