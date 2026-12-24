// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ProviderKind is the kind of provider a HostProviderStatus reports on
// (cell allocation and fencing design §4.26).
type ProviderKind string

const (
	// ProviderVolumePool: a central VolumePool, decided by its
	// volumeprovider; its UID is the VolumePool's.
	ProviderVolumePool ProviderKind = "VolumePool"
	// ProviderNetworkPlugin: a central NetworkPlugin, decided by its
	// networkprovider; its UID is the NetworkPlugin's.
	ProviderNetworkPlugin ProviderKind = "NetworkPlugin"
	// ProviderMachineRuntime: the host's machine runtime, by its Identity
	// name, decided by the runtime through the computelet; its UID is the
	// Host's.
	ProviderMachineRuntime ProviderKind = "MachineRuntime"
)

// ProviderKinds are every ProviderKind.
var ProviderKinds = []ProviderKind{ProviderVolumePool, ProviderNetworkPlugin, ProviderMachineRuntime}

// The conditions of a HostProviderStatus, both placement inputs (design
// §4.26 item 1, FI1).
const (
	// ConditionProviderReady: the provider can service the host now.
	ConditionProviderReady = "Ready"
	// ConditionFenceIntegrityHealthy: the provider has confidence in its
	// exclusion guarantees for the host.
	ConditionFenceIntegrityHealthy = "FenceIntegrityHealthy"
)

// Reasons of a HostProviderStatus's conditions.
const (
	// ReasonOutstandingHostFence (Ready False): a host-wide fence of the
	// provider still cuts the host off.
	ReasonOutstandingHostFence = "OutstandingHostFence"
	// ReasonProviderUnavailable (Ready False or Unknown): the provider
	// cannot say, or cannot serve anyone. On a grant that is not Ready yet:
	// its provider is not ready to serve it.
	ReasonProviderUnavailable = "ProviderUnavailable"
	// ReasonAssessmentUnimplemented (Ready False): the provider does not
	// implement AssessHosts, so nothing says that it serves the host.
	ReasonAssessmentUnimplemented = "AssessmentUnimplemented"
	// ReasonReflectionLost (Ready Unknown, on a cell's copy): the broker can
	// no longer refresh the copy from central.
	ReasonReflectionLost = "ReflectionLost"
	// ReasonFenceIncident (FenceIntegrityHealthy False): an integrity
	// incident of the provider covers the host; the message names it.
	ReasonFenceIncident = "FenceIncident"
)

// IncidentScope is what an integrity incident blocks (design §4.26, FI2).
type IncidentScope string

const (
	// IncidentScopeVolume: one volume's reassignment, on every host.
	IncidentScopeVolume IncidentScope = "Volume"
	// IncidentScopeHost: placements needing the provider, on this host.
	IncidentScopeHost IncidentScope = "Host"
	// IncidentScopeProvider: placements needing the provider, on every
	// affected host.
	IncidentScopeProvider IncidentScope = "Provider"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostProviderStatus is one provider's readiness for one Host incarnation
// (cell allocation and fencing design §4.26). The broker writes its spec
// (central, and the cell's reflected copy), the provider its status: a
// VolumePool's or a network plugin's provider in central, the host's
// hypervisor (its computelet, for the machine runtime) in the cell.
type HostProviderStatus struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   HostProviderStatusSpec
	Status HostProviderStatusStatus
}

// HostProviderStatusSpec names the report's Host incarnation and provider:
// both are immutable, but for the host's generation.
type HostProviderStatusSpec struct {
	HostRef     HostReference
	ProviderRef ProviderReference
	// Addresses are the Host's storage-network addresses, what a host-wide
	// fence is judged against.
	Addresses []string
	// LivenessEpoch moves the report's generation when central finds the
	// provider not live: its Lease expired, or its assessment sequence
	// stands still. Central's report reconciler increments it, so the last
	// assessment, of an older generation, is no longer current and blocks
	// until the provider assesses the host again. It never decreases, and
	// is no epoch of a grant.
	LivenessEpoch int64
}

// ProviderReference names a provider.
type ProviderReference struct {
	Kind ProviderKind
	Name string
	UID  types.UID
}

// HostProviderStatusStatus is the provider's report.
type HostProviderStatusStatus struct {
	// ObservedHostUID is the Host incarnation the provider assessed; it
	// must be spec.hostRef.uid.
	ObservedHostUID types.UID
	// ObservedGeneration is the spec generation the provider assessed.
	ObservedGeneration int64
	// Conditions are Ready and FenceIntegrityHealthy, each written by one
	// writer.
	Conditions []metav1.Condition
	// Incidents are the provider's open integrity incidents that cover the
	// host, with their scopes.
	Incidents []ProviderIncident
	// ExclusionGuarantee is the provider's declaration: Provided when it
	// fences (its FenceIntegrityHealthy is then a placement input),
	// NotProvided when it holds no exclusion (FenceIntegrityHealthy does not
	// apply). Unset is undeclared, and blocks a placement needing the
	// provider. A provider with outstanding obligations or dependent grants
	// cannot withdraw Provided.
	ExclusionGuarantee ExclusionGuarantee
	// EndedHostGeneration is the generation of spec.hostRef, once the provider
	// has ended it: it refuses everything new under that name, for good. That
	// proves that the generation is over, also if nobody in the cell ended it. A
	// machine runtime ends none.
	EndedHostGeneration string
}

// ExclusionGuarantee is what a provider declares about its fencing (user
// decision 2026-12-20).
type ExclusionGuarantee string

const (
	// ExclusionProvided: the provider gives an exclusion guarantee (Ceph,
	// EVPN with network fencing).
	ExclusionProvided ExclusionGuarantee = "Provided"
	// ExclusionNotProvided: the provider holds no exclusion (a runtime
	// without execution fencing).
	ExclusionNotProvided ExclusionGuarantee = "NotProvided"
)

// ExclusionGuarantees are every declared ExclusionGuarantee.
var ExclusionGuarantees = []ExclusionGuarantee{ExclusionProvided, ExclusionNotProvided}

// ProviderIncident is an open integrity incident, by its immutable ID.
type ProviderIncident struct {
	ID    string
	Scope IncidentScope
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostProviderStatusList is a list of HostProviderStatus objects.
type HostProviderStatusList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []HostProviderStatus
}

// HostProviderStatusName is the name of the report on the provider of kind
// and UID providerUID for the Host incarnation hostUID of the ComputeCell
// cellUID: "<cell UID>.<host UID>.<kind, lowercase>.<provider UID>", in
// central and in the cell. A cell says itself what the UIDs of its hosts are,
// so without its own UID in the name it could take the name of another cell's
// report. A provider recreated under its old name (a new UID) never meets a
// report of its predecessor. Validation holds each UID to a DNS label, so a
// name is at most 63+1+63+1+14+1+63 characters.
func HostProviderStatusName(cellUID, hostUID types.UID, kind ProviderKind, providerUID types.UID) string {
	return string(cellUID) + reportSuffix(hostUID, kind, providerUID)
}

// reportSuffix is what follows the cell UID in a report's name.
func reportSuffix(hostUID types.UID, kind ProviderKind, providerUID types.UID) string {
	return "." + string(hostUID) + "." + strings.ToLower(string(kind)) + "." + string(providerUID)
}
