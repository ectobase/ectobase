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

// ComputeCellSpec is the operator's. The cell's labels are its placement
// topology: a Machine's spec.cellSelector, a grant's allowed topology and
// a VolumePool's reachableFrom select over them.
type ComputeCellSpec struct {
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
	// CredentialGeneration is the number in the name of the cell's certificate for
	// central. To raise it takes every certificate issued until then back, at once;
	// the cell has to join again, and keeps its registration. It is never lowered.
	// +optional
	CredentialGeneration int64 `json:"credentialGeneration,omitempty"`
	// FailureDomain is where the cell runs.
	// +optional
	FailureDomain CellFailureDomain `json:"failureDomain,omitempty"`
	// HostRanges are the prefixes that the storage-network addresses of the
	// cell's hosts are in. An address says by them which cell it is of: central
	// fences a lost host of the cell at no other address, and what another cell
	// states about an address in them counts for nothing. They are canonical,
	// set at creation and never changed, and no two cells' overlap. A cell
	// without any has no address that central can fence.
	// +optional
	// +listType=atomic
	HostRanges []string `json:"hostRanges,omitempty"`
}

// CellFailureDomain is where a cell runs.
type CellFailureDomain struct {
	// +optional
	Zone string `json:"zone,omitempty"`
}

// ComputeCellStatus: registration, health, classes and network profiles
// are the cell's broker's; conditions are one writer each (spec §4).
type ComputeCellStatus struct {
	// Registration binds the cell's CellIdentity and its principal.
	// +optional
	Registration *CellRegistration `json:"registration,omitempty"`
	// Health is the broker's report.
	// +optional
	Health *CellHealth `json:"health,omitempty"`
	// Classes reports the cell's capacity per machine class, written by its
	// broker's capacity reporter.
	// +optional
	// +listType=map
	// +listMapKey=name
	Classes []CellClassStatus `json:"classes,omitempty"`
	// NetworkProfiles are the combinations of network plugins the cell's
	// live hosts have, deduplicated, written by its broker's capacity
	// reporter: the central scheduler places a Machine only on a cell one
	// of whose profiles realizes every NIC. Capacity is left out.
	// +optional
	// +listType=atomic
	NetworkProfiles []CellNetworkProfile `json:"networkProfiles,omitempty"`
	// Conditions: the broker's cell-owned ones and central's, Lost among
	// them (written by central; only an operator clears it).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Providers are the central providers that apply to the cell, projected
	// by central's controller manager: the VolumePools reachable from the
	// cell's labels or holding a grant assigned to it, the network plugins
	// its network profiles list or a grant assigned to it names, and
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
	// Endpoint is where the cell's API is and which CAs its certificates are of,
	// written by its broker. The providers connect to it, and every other cell
	// gets the CAs. A cell without one takes no work (Trusted). It is replaced,
	// never taken away.
	// +optional
	Endpoint *CellEndpoint `json:"endpoint,omitempty"`
	// ServingProviders are the providers whose Lease in the cell is live, by its
	// broker's observation: a delegated Machine is placed only where every
	// provider of its volumes and interfaces is one of them.
	// +optional
	// +listType=atomic
	ServingProviders []CellServingProvider `json:"servingProviders,omitempty"`
	// TrustConfirmed is the number of the newest bundle of CAs (central's
	// ConfigMap ectobase-trust) that the cell has, every host of it that needs it
	// included, written by its broker. 0: none yet.
	// +optional
	TrustConfirmed int64 `json:"trustConfirmed,omitempty"`
}

// CellEndpoint is where a cell's API is.
type CellEndpoint struct {
	// Server is its URL: https, a host and maybe a port, nothing else.
	Server string `json:"server"`
	// CABundle are the CAs (PEM, certificates only) that its certificates are
	// of: one, or two while the cell changes its CA's key.
	CABundle []byte `json:"caBundle"`
}

// CellServingProvider is a provider that serves a cell.
type CellServingProvider struct {
	// Kind is VolumePool or NetworkPlugin.
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// CellHost is one current Host incarnation of a cell.
type CellHost struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
	// +optional
	// +listType=atomic
	Addresses []string `json:"addresses,omitempty"`
	// Generation is the host's present one, "" before its computelet took one.
	// +optional
	Generation string `json:"generation,omitempty"`
	// Lost: the cell declared the host lost.
	// +optional
	Lost bool `json:"lost,omitempty"`
}

// CellProvider is one provider that applies to a cell.
type CellProvider struct {
	// Kind is VolumePool or NetworkPlugin.
	Kind string    `json:"kind"`
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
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

// ComputeCell is a cell registered with central, the unit of central
// compute placement (direct cell placement): its principal, its capacity
// and its health. Central selects a cell; the cell selects a host.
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

// CellClassStatus is the cell's capacity for one machine class.
type CellClassStatus struct {
	// Name is the MachineClass name.
	Name string `json:"name"`
	// Allocatable is how many more instances of the class the cell can
	// place, computed by the cell against its hosts.
	Allocatable int64 `json:"allocatable"`
	// Allocated is how many instances of the class the cell has already
	// accounted for in Allocatable.
	Allocated int64 `json:"allocated"`
}

// CellNetworkProfile is the network plugins some live host of a cell has.
type CellNetworkProfile struct {
	// +listType=map
	// +listMapKey=name
	Plugins []CellNetworkPlugin `json:"plugins"`
}

// CellNetworkPlugin is one network plugin of a profile: a host's
// NetworkPlugin without its capacity.
type CellNetworkPlugin struct {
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
