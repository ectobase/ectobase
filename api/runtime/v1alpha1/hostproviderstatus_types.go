// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// ProviderKind is the kind of provider a HostProviderStatus reports on.
type ProviderKind string

const (
	ProviderVolumePool     ProviderKind = ProviderKind(runtimeapi.ProviderVolumePool)
	ProviderNetworkPlugin  ProviderKind = ProviderKind(runtimeapi.ProviderNetworkPlugin)
	ProviderMachineRuntime ProviderKind = ProviderKind(runtimeapi.ProviderMachineRuntime)
)

// MachineRuntimeProvider is the provider name of a host's machine runtime
// report; its UID is the Host's.
const MachineRuntimeProvider = "machineruntime"

// The conditions of a HostProviderStatus and their reasons (runtimeapi).
const (
	ConditionProviderReady         = runtimeapi.ConditionProviderReady
	ConditionFenceIntegrityHealthy = runtimeapi.ConditionFenceIntegrityHealthy
	ReasonOutstandingHostFence     = runtimeapi.ReasonOutstandingHostFence
	ReasonProviderUnavailable      = runtimeapi.ReasonProviderUnavailable
	ReasonReflectionLost           = runtimeapi.ReasonReflectionLost
	ReasonAssessmentUnimplemented  = runtimeapi.ReasonAssessmentUnimplemented
	ReasonFenceIncident            = runtimeapi.ReasonFenceIncident
)

// IncidentScope is what an integrity incident blocks.
type IncidentScope string

const (
	IncidentScopeVolume   IncidentScope = IncidentScope(runtimeapi.IncidentScopeVolume)
	IncidentScopeHost     IncidentScope = IncidentScope(runtimeapi.IncidentScopeHost)
	IncidentScopeProvider IncidentScope = IncidentScope(runtimeapi.IncidentScopeProvider)
)

// HostProviderStatusName is the name of the report on the provider of kind
// and UID providerUID for the Host incarnation hostUID of the ComputeCell
// cellUID.
func HostProviderStatusName(cellUID, hostUID types.UID, kind ProviderKind, providerUID types.UID) string {
	return runtimeapi.HostProviderStatusName(cellUID, hostUID, runtimeapi.ProviderKind(kind), providerUID)
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostProviderStatus is one provider's readiness for one Host incarnation
// (cell allocation and fencing design §4.26), named
// "<cell UID>.<host UID>.<provider kind, lowercase>.<provider UID>", the cell
// UID being its ComputeCell's. The broker writes
// its spec, the provider its status: a VolumePool's or a network plugin's
// provider in central, from which the broker reflects it into the cell; the
// host's computelet, for its machine runtime, in the cell, from which the
// broker reflects it into central. A placement needs, for every provider it
// uses, a current report with Ready and FenceIntegrityHealthy True.
type HostProviderStatus struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec HostProviderStatusSpec `json:"spec"`
	// +optional
	Status HostProviderStatusStatus `json:"status,omitempty"`
}

// HostProviderStatusSpec names the report's Host incarnation and provider:
// both are immutable, but for the host's generation.
type HostProviderStatusSpec struct {
	HostRef     HostReference     `json:"hostRef"`
	ProviderRef ProviderReference `json:"providerRef"`
	// Addresses are the Host's storage-network addresses, what a host-wide
	// fence is judged against.
	// +optional
	// +listType=atomic
	Addresses []string `json:"addresses,omitempty"`
	// LivenessEpoch moves the report's generation when central finds the
	// provider not live: its Lease expired, or its assessment sequence
	// stands still. Central's report reconciler increments it, so the last
	// assessment, of an older generation, is no longer current and blocks
	// until the provider assesses the host again. It never decreases, and
	// is no epoch of a grant.
	// +optional
	LivenessEpoch int64 `json:"livenessEpoch,omitempty"`
}

// ProviderReference names a provider: a VolumePool (its UID), a network
// plugin (its NetworkPlugin's UID), or the host's machine runtime (by its
// Identity name; the Host's UID).
type ProviderReference struct {
	Kind ProviderKind `json:"kind"`
	Name string       `json:"name"`
	UID  types.UID    `json:"uid"`
}

// HostProviderStatusStatus is the provider's report.
type HostProviderStatusStatus struct {
	// ObservedHostUID is the Host incarnation the provider assessed; it is
	// spec.hostRef.uid.
	// +optional
	ObservedHostUID types.UID `json:"observedHostUID,omitempty"`
	// ObservedGeneration is the spec generation the provider assessed.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Conditions are Ready and FenceIntegrityHealthy, each applied by its
	// one writer under its own field manager.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Incidents are the provider's open integrity incidents that cover the
	// host, by immutable ID, with their scopes.
	// +optional
	// +listType=map
	// +listMapKey=id
	Incidents []ProviderIncident `json:"incidents,omitempty"`
	// ExclusionGuarantee is the provider's declaration: Provided when it
	// fences (its FenceIntegrityHealthy is then a placement input), NotProvided
	// when it holds no exclusion (FenceIntegrityHealthy does not apply).
	// Unset is undeclared, and blocks a placement needing the provider. A
	// provider with outstanding obligations or dependent grants cannot
	// withdraw Provided.
	// +optional
	ExclusionGuarantee ExclusionGuarantee `json:"exclusionGuarantee,omitempty"`
	// EndedHostGeneration is the generation of spec.hostRef, once the provider
	// has ended it: it refuses everything new under that name, for good. That
	// proves that the generation is over, also if nobody in the cell ended it. A
	// machine runtime ends none.
	// +optional
	EndedHostGeneration string `json:"endedHostGeneration,omitempty"`
}

// ExclusionGuarantee is what a provider declares about its fencing.
type ExclusionGuarantee string

const (
	ExclusionProvided    ExclusionGuarantee = ExclusionGuarantee(runtimeapi.ExclusionProvided)
	ExclusionNotProvided ExclusionGuarantee = ExclusionGuarantee(runtimeapi.ExclusionNotProvided)
)

// ProviderIncident is an open integrity incident.
type ProviderIncident struct {
	ID    string        `json:"id"`
	Scope IncidentScope `json:"scope"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostProviderStatusList is a list of HostProviderStatus objects.
type HostProviderStatusList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []HostProviderStatus `json:"items"`
}
