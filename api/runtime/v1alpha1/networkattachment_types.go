// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// NetworkAttachmentSpec is a grant of network access for one interface of one instance.
type NetworkAttachmentSpec struct {
	// ClassName selects the network provider.
	ClassName    string `json:"className"`
	InstanceName string `json:"instanceName"`
	Interface    string `json:"interface"`
	// BackendRef is the user-owned provider object, copied verbatim from the Machine.
	// +optional
	BackendRef *TypedObjectReference `json:"backendRef,omitempty"`
	// Parameters is opaque provider input, copied verbatim from the Machine.
	// +optional
	Parameters *runtime.RawExtension `json:"parameters,omitempty"`
	// +optional
	PoolRef *LocalObjectReference `json:"poolRef,omitempty"`
	Epoch   int64                 `json:"epoch"`
	Mode    GrantMode             `json:"mode"`
}

// NetworkAttachmentStatus is written by the grant's network provider: its phase,
// topology and context, whether it can be held from two hosts at once, and
// the epoch it promoted the grant at.
type NetworkAttachmentStatus struct {
	// Phase is the grant's progress; empty means Pending.
	// +optional
	Phase GrantPhase `json:"phase,omitempty"`
	// AllowedTopology lists the pools, as label selectors over MachinePool
	// labels, on which the provider can realize the grant. Any term may match;
	// empty once Constrained means any pool.
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
	// Context is opaque provider data for the pool's node agents, written once the grant is Ready.
	// +optional
	Context []byte `json:"context,omitempty"`
	// LiveMigration says the provider can hold the grant from two hosts at
	// once (dual-hold), as a live migration needs.
	// +optional
	LiveMigration bool `json:"liveMigration,omitempty"`
	// PromotedEpoch is the epoch at which the provider promoted the grant
	// from a migration target to active.
	// +optional
	PromotedEpoch int64 `json:"promotedEpoch,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachment grants an instance's interface access to a network provider.
type NetworkAttachment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NetworkAttachmentSpec   `json:"spec,omitempty"`
	Status NetworkAttachmentStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachmentList is a list of NetworkAttachment objects.
type NetworkAttachmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []NetworkAttachment `json:"items"`
}
