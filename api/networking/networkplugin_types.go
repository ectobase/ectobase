// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networking

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ConditionNetworkPluginReady: the plugin's networkprovider serves it.
const ConditionNetworkPluginReady = "Ready"

// NetworkPluginSpec is the operator's registration of a network plugin's
// provider: identity only. The provider's own configuration stays in the
// provider's API.
type NetworkPluginSpec struct {
	// IdentityRef is the plugin's provider: the ServiceAccount
	// ectobase-providers/<name> of UID uid, the one identity central admits
	// as the plugin's provider (its Fence entries and its reports). Every
	// replica of the provider shares it. Changing it replaces the
	// provider's identity, and the old one is refused from then on.
	IdentityRef ProviderIdentityReference
	// HostReadiness Required makes the plugin's per-host readiness a
	// placement requirement, from then on (as a VolumePool's).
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

// NetworkPluginStatus is written by the plugin's provider.
type NetworkPluginStatus struct {
	// Capabilities are what the plugin's NetworkRuntime supports, as it
	// advertises it: address-fencing (NetworkPluginCapabilityAddressFencing).
	// They do not change with its readiness: one that cannot be reached keeps
	// the last it advertised.
	Capabilities []string
	// Conditions holds Ready.
	Conditions []metav1.Condition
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
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   NetworkPluginSpec
	Status NetworkPluginStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkPluginList is a list of NetworkPlugin objects.
type NetworkPluginList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []NetworkPlugin
}
