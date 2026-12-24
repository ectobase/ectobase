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
	CellRef *CellObjectReference `json:"cellRef,omitempty"`
	Epoch   int64                `json:"epoch"`
	Mode    GrantMode            `json:"mode"`
	// StorageProviderRef is the VolumePool that serves the grant, by name
	// and UID: set once, when the Volume is placed and the pool registered,
	// and immutable. A cell reads the provider of a delivered grant from
	// it, never from a label (design §4.26); a grant without one fits no
	// host.
	// +optional
	StorageProviderRef *StorageProviderReference `json:"storageProviderRef,omitempty"`
	// Delegation is the range of volume epochs a cell may use after
	// this grant's own: set on every grant of an assignment, which no host
	// ever holds, and on no other. Immutable.
	// +optional
	Delegation *EpochDelegation `json:"delegation,omitempty"`
	// AssignmentRef is set on every grant of an execution, and on no other:
	// the assignment, and its grant this one derives from. Immutable.
	// +optional
	AssignmentRef *GrantAssignmentReference `json:"assignmentRef,omitempty"`
}

// VolumeAttachmentStatus is written by the volumeprovider of the Volume's pool:
// the grant's phase, topology and connection, whether its VolumeClass allows
// a live migration's dual hold, the epoch it promoted the grant at, and Ready.
type VolumeAttachmentStatus struct {
	// Phase is the grant's progress; empty means Pending.
	// +optional
	Phase GrantPhase `json:"phase,omitempty"`
	// AllowedTopology lists the cells, as label selectors over ComputeCell
	// labels, on which the provider can realize the grant. Any term may match;
	// empty once Constrained means any cell.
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
	// Handover is how the holder before this one ended, on the grant of a
	// live migration's target. Absent or Pending means that it is not decided,
	// never that it ended well. What the provider does to end that holder is
	// written before it does it, and the result with promotedEpoch.
	// +optional
	Handover *VolumeHandover `json:"handover,omitempty"`
	// HostBinding is the host the cell committed the grant to, written by
	// the cell's broker on the central grant, and delivered to the cell copy,
	// so that the host knows which binding it lets go of. It is never
	// removed, only replaced by a higher revision, so that no revision is used
	// twice.
	// +optional
	HostBinding *HostBinding `json:"hostBinding,omitempty"`
	// Authorization is the provider's permission for the current
	// hostBinding, written by the volumeprovider on the central grant only
	// for the binding revision it shows, and delivered by the broker to the
	// cell copy. Absent while nothing is authorized; Authorized says why.
	// +optional
	Authorization *VolumeAuthorization `json:"authorization,omitempty"`
	// Conditions holds Ready, whether the grant is published, and, once it
	// has a hostBinding, Authorized, whether its provider permits that
	// binding. Neither implies the other.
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
