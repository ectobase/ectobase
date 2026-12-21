// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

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
	Pool string
	// Lifecycle: Active, Cordoned (no new placement), Draining (Machines
	// migrated or deleted), Retired (empty, verified; final).
	Lifecycle CellLifecycle
	// Revoked denies the cell's principal at once (emergency revocation).
	Revoked bool
	// FailureDomain is where the cell runs.
	FailureDomain CellFailureDomain
}

// CellFailureDomain is where a cell runs.
type CellFailureDomain struct {
	Zone string
}

// ComputeCellStatus: registration and health are the cell's broker's;
// conditions are one writer each (spec §4).
type ComputeCellStatus struct {
	Registration *CellRegistration
	Health       *CellHealth
	Conditions   []metav1.Condition
	// Providers are the central providers that apply to the cell, projected
	// by central's controller manager: the VolumePools reachable from the
	// cell's MachinePool or holding a grant assigned to it, the network
	// plugins its MachinePool reports or a grant assigned to it names, and
	// every provider with an outstanding obligation (a Fence) of an instance
	// of the cell, until the obligation is settled. Stable identity and
	// applicability only, never readiness: the broker reads it from its own
	// ComputeCell, and reads no provider object (design §4.26).
	Providers []CellProvider
	// Hosts are the cell's current Host incarnations with their
	// storage-network addresses, written by its broker: central makes one
	// HostProviderStatus per host and provider from them (design §4.26).
	Hosts []CellHost
}

// CellHost is one current Host incarnation of a cell.
type CellHost struct {
	Name      string
	UID       types.UID
	Addresses []string
}

// CellProvider is one provider that applies to a cell.
type CellProvider struct {
	// Kind is VolumePool or NetworkPlugin.
	Kind string
	Name string
	UID  types.UID
	// ReadinessRequired: the provider's registration requires readiness.
	ReadinessRequired bool
}

// CellRegistration binds the cell's CellIdentity and its principal
// (spec §3.5), set by the broker's compare-and-swap.
type CellRegistration struct {
	// CellIdentityUID is the UID of the cell's CellIdentity "local".
	CellIdentityUID types.UID
	// PrincipalUID is the UID of the ServiceAccount ectobase-cells/<cell>
	// that registered; the central authorizer accepts no other.
	PrincipalUID types.UID
	RegisteredAt metav1.Time
}

// CellHealth is the broker's report (spec §4).
type CellHealth struct {
	// Sequence increases by one with every report.
	Sequence int64
	// ReportedAt is the broker's clock, informative only.
	ReportedAt metav1.Time
	Hosts      CellHostCounts
}

// CellHostCounts overlap: a host can be lost and quarantined, say.
type CellHostCounts struct {
	Total, Ready, Lost, Unavailable, Draining, Quarantined, Schedulable int32
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// ComputeCell is a cell registered with central: its designated pool, its
// principal and its health.
type ComputeCell struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   ComputeCellSpec
	Status ComputeCellStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// ComputeCellList is a list of ComputeCell objects.
type ComputeCellList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []ComputeCell
}

// CellReference names a ComputeCell by name and UID.
type CellReference struct {
	Name string
	UID  types.UID
}
