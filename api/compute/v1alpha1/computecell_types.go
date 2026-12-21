// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// CellLifecycle is a cell's operator-driven lifecycle (cell-controllers
// spec §3.6).
type CellLifecycle string

const (
	CellActive   CellLifecycle = "Active"
	CellCordoned CellLifecycle = "Cordoned"
	CellDraining CellLifecycle = "Draining"
	CellRetired  CellLifecycle = "Retired"
)

// ComputeCellSpec is the operator's.
type ComputeCellSpec struct {
	// Pool is the cell's designated MachinePool, whose spec.cellRef names
	// this cell back. Immutable.
	Pool string `json:"pool"`
	// Lifecycle: Active (the default), Cordoned (no new placement),
	// Draining (Machines migrated or deleted), Retired (empty, verified;
	// final). A cell is created Active or Cordoned; it moves Active ↔
	// Cordoned ↔ Draining → Retired.
	// +optional
	// +kubebuilder:default=Active
	Lifecycle CellLifecycle `json:"lifecycle,omitempty"`
	// Revoked denies the cell's principal at once (emergency revocation).
	// +optional
	Revoked bool `json:"revoked,omitempty"`
	// FailureDomain is where the cell runs.
	// +optional
	FailureDomain CellFailureDomain `json:"failureDomain,omitempty"`
}

// CellFailureDomain is where a cell runs.
type CellFailureDomain struct {
	// +optional
	Zone string `json:"zone,omitempty"`
}

// ComputeCellStatus: registration and health are the cell's broker's;
// conditions are one writer each (spec §4).
type ComputeCellStatus struct {
	// Registration binds the cell's CellIdentity and its principal.
	// +optional
	Registration *CellRegistration `json:"registration,omitempty"`
	// Health is the broker's report.
	// +optional
	Health *CellHealth `json:"health,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Providers are the central providers that apply to the cell, projected
	// by central's controller manager: the VolumePools reachable from the
	// cell's MachinePool or holding a grant assigned to it, the network
	// plugins its MachinePool reports or a grant assigned to it names, and
	// every provider with an outstanding obligation (a Fence) of an instance
	// of the cell, until the obligation is settled. Stable identity and
	// applicability only, never readiness: the broker reads it from its own
	// ComputeCell, and reads no provider object (design §4.26).
	// +optional
	// +listType=atomic
	Providers []CellProvider `json:"providers,omitempty"`
	// Hosts are the cell's current Host incarnations with their
	// storage-network addresses, written by its broker: central makes one
	// HostProviderStatus per host and provider from them (design §4.26).
	// +optional
	// +listType=atomic
	Hosts []CellHost `json:"hosts,omitempty"`
}

// CellHost is one current Host incarnation of a cell.
type CellHost struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
	// +optional
	// +listType=atomic
	Addresses []string `json:"addresses,omitempty"`
}

// CellProvider is one provider that applies to a cell.
type CellProvider struct {
	// Kind is VolumePool or NetworkPlugin.
	Kind string    `json:"kind"`
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
	// ReadinessRequired: the provider's registration requires readiness.
	// +optional
	ReadinessRequired bool `json:"readinessRequired,omitempty"`
}

// CellRegistration binds the cell's CellIdentity and its principal
// (spec §3.5), set by the broker's compare-and-swap.
type CellRegistration struct {
	// CellIdentityUID is the UID of the cell's CellIdentity "local".
	CellIdentityUID types.UID `json:"cellIdentityUID"`
	// PrincipalUID is the UID of the ServiceAccount ectobase-cells/<cell>
	// that registered; the central authorizer accepts no other.
	PrincipalUID types.UID   `json:"principalUID"`
	RegisteredAt metav1.Time `json:"registeredAt"`
}

// CellHealth is the broker's report (spec §4).
type CellHealth struct {
	// Sequence increases by one with every report.
	Sequence int64 `json:"sequence"`
	// ReportedAt is the broker's clock, informative only.
	ReportedAt metav1.Time    `json:"reportedAt"`
	Hosts      CellHostCounts `json:"hosts"`
}

// CellHostCounts overlap: a host can be lost and quarantined, say.
type CellHostCounts struct {
	Total       int32 `json:"total"`
	Ready       int32 `json:"ready"`
	Lost        int32 `json:"lost"`
	Unavailable int32 `json:"unavailable"`
	Draining    int32 `json:"draining"`
	Quarantined int32 `json:"quarantined"`
	Schedulable int32 `json:"schedulable"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// ComputeCell is a cell registered with central: its designated pool, its
// principal and its health.
type ComputeCell struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ComputeCellSpec   `json:"spec,omitempty"`
	Status ComputeCellStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// ComputeCellList is a list of ComputeCell objects.
type ComputeCellList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []ComputeCell `json:"items"`
}

// CellReference names a ComputeCell by name and UID.
type CellReference struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}
