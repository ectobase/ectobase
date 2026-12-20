// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// VolumeAttachmentSpec is a grant of access to one volume for one instance.
type VolumeAttachmentSpec struct {
	VolumeRef    LocalObjectReference `json:"volumeRef"`
	InstanceName string               `json:"instanceName"`
	// InstanceUID is the UID of the instance InstanceName names (on a cell
	// copy: of the central instance). Set on create, immutable with
	// InstanceName (cell-controllers spec §12).
	InstanceUID types.UID `json:"instanceUID"`
	Volume      string    `json:"volume"`
	// +optional
	PoolRef *LocalObjectReference `json:"poolRef,omitempty"`
	Epoch   int64                 `json:"epoch"`
	Mode    GrantMode             `json:"mode"`
	// StorageProviderRef is the VolumePool that serves the grant, by name
	// and UID: set once, when the Volume is placed, and immutable. A cell
	// reads the provider of a delivered grant from it, never from a label
	// (design §4.26).
	// +optional
	StorageProviderRef *StorageProviderReference `json:"storageProviderRef,omitempty"`
}

// VolumeAttachmentStatus is written by the volumeprovider of the Volume's pool:
// the grant's phase, topology and connection, whether its VolumeClass allows
// a live migration's dual hold, the epoch it promoted the grant at, and Ready.
type VolumeAttachmentStatus struct {
	// Phase is the grant's progress; empty means Pending.
	// +optional
	Phase GrantPhase `json:"phase,omitempty"`
	// AllowedTopology lists the pools, as label selectors over MachinePool
	// labels, on which the provider can realize the grant. Any term may match;
	// empty once Constrained means any pool.
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
	// Context is the protobuf-encoded ERI VolumeConnection, written once the grant is Ready.
	// +optional
	Context []byte `json:"context,omitempty"`
	// LiveMigration says a live migration may hold the grant from two hosts
	// at once (dual-hold): its VolumeClass allows it AND its pool's
	// VolumeRuntime implements the writer handoff (cell allocation and
	// fencing design §4.24). Policy can only take it away.
	// +optional
	LiveMigration bool `json:"liveMigration,omitempty"`
	// LiveMigrationRefusal says why liveMigration is false; empty when it is
	// true.
	// +optional
	LiveMigrationRefusal LiveMigrationRefusal `json:"liveMigrationRefusal,omitempty"`
	// PromotedEpoch is the epoch at which the provider promoted the grant
	// from a migration target to active.
	// +optional
	PromotedEpoch int64 `json:"promotedEpoch,omitempty"`
	// Conditions holds Ready: whether the grant is published.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeAttachment grants an instance access to a volume.
type VolumeAttachment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   VolumeAttachmentSpec   `json:"spec,omitempty"`
	Status VolumeAttachmentStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeAttachmentList is a list of VolumeAttachment objects.
type VolumeAttachmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []VolumeAttachment `json:"items"`
}
