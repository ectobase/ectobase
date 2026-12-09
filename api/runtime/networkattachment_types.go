// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
)

// NetworkAttachmentSpec is a grant of network access for one interface of one instance.
type NetworkAttachmentSpec struct {
	// ClassName selects the network provider.
	ClassName    string
	InstanceName string
	Interface    string
	// BackendRef is the user-owned provider object, copied verbatim from the Machine.
	BackendRef *TypedObjectReference
	// Parameters is opaque provider input, copied verbatim from the Machine.
	Parameters *kruntime.RawExtension
	PoolRef    *LocalObjectReference
	Epoch      int64
	Mode       GrantMode
}

// NetworkAttachmentStatus is written by the grant's network provider: its phase,
// topology and context, whether it can be held from two hosts at once, and
// the epoch it promoted the grant at.
type NetworkAttachmentStatus struct {
	// Phase is the grant's progress; empty means Pending.
	Phase GrantPhase
	// AllowedTopology lists the pools, as label selectors over MachinePool
	// labels, on which the provider can realize the grant. Any term may match;
	// empty once Constrained means any pool.
	AllowedTopology []metav1.LabelSelector
	// Context is opaque provider data for the pool's node agents, written once the grant is Ready.
	Context []byte
	// LiveMigration says the provider can hold the grant from two hosts at
	// once (dual-hold), as a live migration needs.
	LiveMigration bool
	// PromotedEpoch is the epoch at which the provider promoted the grant
	// from a migration target to active.
	PromotedEpoch int64
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachment grants an instance's interface access to a network provider.
type NetworkAttachment struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   NetworkAttachmentSpec
	Status NetworkAttachmentStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachmentList is a list of NetworkAttachment objects.
type NetworkAttachmentList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []NetworkAttachment
}
