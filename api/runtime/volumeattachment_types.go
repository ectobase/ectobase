// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// VolumeAttachmentSpec is a grant of access to one volume for one instance.
type VolumeAttachmentSpec struct {
	VolumeRef    LocalObjectReference
	InstanceName string
	// InstanceUID is the UID of the instance InstanceName names (on a cell
	// copy: of the central instance). Set on create, immutable with
	// InstanceName: the grant's scope follows its instance by this identity,
	// never by its mutable ownerReference (cell-controllers spec §12).
	InstanceUID types.UID
	Volume      string
	PoolRef     *LocalObjectReference
	Epoch       int64
	Mode        GrantMode
	// StorageProviderRef is the VolumePool that serves the grant, by name
	// and UID: set once, when the Volume is placed, and immutable. A cell
	// reads the provider of a delivered grant from it, never from a label
	// (design §4.26).
	StorageProviderRef *StorageProviderReference
}

// VolumeAttachmentStatus is written by the volumeprovider of the Volume's pool:
// the grant's phase, topology and connection, whether its VolumeClass allows
// a live migration's dual hold, the epoch it promoted the grant at, and Ready.
type VolumeAttachmentStatus struct {
	// Phase is the grant's progress; empty means Pending.
	Phase GrantPhase
	// AllowedTopology lists the pools, as label selectors over MachinePool
	// labels, on which the provider can realize the grant. Any term may match;
	// empty once Constrained means any pool.
	AllowedTopology []metav1.LabelSelector
	// Context is the protobuf-encoded ERI VolumeConnection, written once the grant is Ready.
	Context []byte
	// LiveMigration says a live migration may hold the grant from two hosts
	// at once (dual-hold): its VolumeClass allows it AND its pool's
	// VolumeRuntime implements the writer handoff (cell allocation and
	// fencing design §4.24). Policy can only take it away.
	LiveMigration bool
	// LiveMigrationRefusal says why LiveMigration is false; empty when it is
	// true.
	LiveMigrationRefusal LiveMigrationRefusal
	// PromotedEpoch is the epoch at which the provider promoted the grant
	// from a migration target to active.
	PromotedEpoch int64
	// Conditions holds Ready: whether the grant is published.
	Conditions []metav1.Condition
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeAttachment grants an instance access to a volume.
type VolumeAttachment struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   VolumeAttachmentSpec
	Status VolumeAttachmentStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeAttachmentList is a list of VolumeAttachment objects.
type VolumeAttachmentList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []VolumeAttachment
}
