// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ConditionNetworkPluginReady: the plugin's networkprovider serves it.
const ConditionNetworkPluginReady = "Ready"

const (
	// ReasonReady: the plugin's NetworkRuntime endpoint passed its probe and
	// contract check.
	ReasonReady = "Ready"
	// ReasonEndpointsUnavailable: it did not.
	ReasonEndpointsUnavailable = "EndpointsUnavailable"
)

// NetworkPluginCapabilityAddressFencing is the capability of a plugin whose
// NetworkRuntime advertises eri.ectobase.dev/address-fencing: central gives
// a lost host's storage-network addresses to no other network provider.
const NetworkPluginCapabilityAddressFencing = "address-fencing"

// NetworkPluginSpec is the operator's registration of a network plugin's
// provider: identity only. The provider's own configuration stays in the
// provider's API.
type NetworkPluginSpec struct {
	// IdentityRef is the plugin's provider: the ServiceAccount
	// ectobase-providers/<name> of UID uid, the one identity central admits
	// as the plugin's provider (its Fence entries and its reports). Every
	// replica of the provider shares it. Changing it replaces the
	// provider's identity, and the old one is refused from then on.
	IdentityRef ProviderIdentityReference `json:"identityRef"`
	// HostReadiness Required makes the plugin's per-host readiness a
	// placement requirement, from then on (as a VolumePool's).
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

// NetworkPluginStatus is written by the plugin's provider.
type NetworkPluginStatus struct {
	// Capabilities are what the plugin's NetworkRuntime supports, as it
	// advertises it: address-fencing (NetworkPluginCapabilityAddressFencing).
	// They do not change with its readiness: one that cannot be reached keeps
	// the last it advertised.
	// +optional
	// +listType=set
	Capabilities []string `json:"capabilities,omitempty"`
	// Conditions holds Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkPlugin registers a network plugin's provider with central (cell
// allocation and fencing design §4.26): its name is the plugin's, the name
// hosts advertise and classes name, and its UID is the provider UID the
// plugin's HostProviderStatus reports carry, so a plugin registered again
// under its name is another provider.
type NetworkPlugin struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec NetworkPluginSpec `json:"spec"`
	// +optional
	Status NetworkPluginStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkPluginList is a list of NetworkPlugin objects.
type NetworkPluginList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []NetworkPlugin `json:"items"`
}
