// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachineInstanceSpec is the realization of one Machine at one epoch.
type MachineInstanceSpec struct {
	MachineRef MachineReference `json:"machineRef"`
	Epoch      int64            `json:"epoch"`
	Role       Role             `json:"role"`
	// Power is the desired power state, copied from the Machine.
	// +optional
	Power Power `json:"power,omitempty"`
	// Class is the machine class resolved when the instance was expanded.
	Class InstanceClass `json:"class"`
	// CellSelector restricts the cells the instance may be placed on: it
	// selects over ComputeCell labels.
	// +optional
	CellSelector *metav1.LabelSelector `json:"cellSelector,omitempty"`
	// CellRef is the ComputeCell the scheduler placed the instance on, by
	// name and UID: set once (the commit), never changed. A cell recreated
	// under the name is another cell, and inherits nothing.
	// +optional
	CellRef *CellObjectReference `json:"cellRef,omitempty"`
	// PreviousCellRef is the cell the previous epoch's instance was placed
	// on, set by the instance controller when it expands the next epoch. The
	// scheduler prefers it among the cells that fit.
	// +optional
	PreviousCellRef *CellObjectReference `json:"previousCellRef,omitempty"`
	// AvoidCells are cells that had no host for the Machine in an earlier attempt
	// to move it, by name: the scheduler takes one of them only if no other cell
	// fits. It goes before previousCellRef.
	// +optional
	// +listType=atomic
	AvoidCells []string `json:"avoidCells,omitempty"`
	// HostRef is the host incarnation the host scheduler bound the instance
	// to: the Host's name and UID. It is set only on a cell copy.
	// +optional
	HostRef *HostReference `json:"hostRef,omitempty"`
	// Migration, on a live migration's source, carries the target's endpoint.
	// +optional
	Migration *InstanceMigration `json:"migration,omitempty"`
	// MigrationGroup, on a live migration's target, is the source host's
	// migration group: the host scheduler binds the target only to a host of
	// the same group.
	// +optional
	MigrationGroup string `json:"migrationGroup,omitempty"`
	// TargetHostRef is the host a migration's hint asks the instance to be
	// bound to.
	// +optional
	TargetHostRef *LocalObjectReference `json:"targetHostRef,omitempty"`
	// Reservation is set on an instance that only holds a place yet: the next run
	// of a Machine that moves. It has no grants, and nobody acts on it: no
	// provider, and no computelet. It says what its grants will ask of a cell and
	// a host, so that it is placed by that. It is set when the instance is made,
	// and removed once: the instance then gets its grants, on the host it has.
	// +optional
	Reservation *InstanceReservation `json:"reservation,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []InstanceInterface `json:"interfaces,omitempty"`
	// Volumes are the machine's disks, in the Machine's order. The first entry
	// is the boot volume.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []InstanceVolume `json:"volumes,omitempty"`
	// Delegation is the range of Machine epochs an assignment's cell may use:
	// required on role Assignment, forbidden on any other. Immutable.
	// +optional
	Delegation *EpochDelegation `json:"delegation,omitempty"`
	// AssignmentRef is the assignment an execution belongs to: required on
	// role Execution, forbidden on any other. Immutable.
	// +optional
	AssignmentRef *AssignmentReference `json:"assignmentRef,omitempty"`
}

// InstanceReservation is what an instance without grants asks of its cell and
// host, taken from the grants of the run before.
type InstanceReservation struct {
	// Interfaces are those of spec.interfaces, by name.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []ReservedInterface `json:"interfaces,omitempty"`
	// Volumes are those of spec.volumes that have an attachment, by name.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []ReservedVolume `json:"volumes,omitempty"`
}

// ReservedInterface is what the NetworkAttachment of an interface will ask for:
// see NetworkAttachmentSpec, and allowedTopology in its status.
type ReservedInterface struct {
	Name string `json:"name"`
	// +optional
	PluginRef *NetworkPluginReference `json:"pluginRef,omitempty"`
	// +optional
	// +listType=atomic
	Selectors []NetworkPluginSelector `json:"selectors,omitempty"`
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
}

// ReservedVolume is what the VolumeAttachment of a volume will ask for: see
// VolumeAttachmentSpec, and allowedTopology in its status.
type ReservedVolume struct {
	Name string `json:"name"`
	// +optional
	StorageProviderRef *StorageProviderReference `json:"storageProviderRef,omitempty"`
	// Driver is the volume driver that a volume plugin of the host has to serve.
	// +optional
	Driver string `json:"driver,omitempty"`
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
}

// InstanceInterface links an interface to its NetworkAttachment.
type InstanceInterface struct {
	Name           string `json:"name"`
	AttachmentName string `json:"attachmentName"`
}

// InstanceVolume links a volume to its VolumeAttachment, or describes host-local scratch.
type InstanceVolume struct {
	Name string `json:"name"`
	// +optional
	AttachmentName string `json:"attachmentName,omitempty"`
	// +optional
	EmptyDisk *EmptyDiskSource `json:"emptyDisk,omitempty"`
}

// MachineInstanceStatus reports the instance's progress.
type MachineInstanceStatus struct {
	// Host is the host the instance runs on, written by its computelet.
	// +optional
	Host string `json:"host,omitempty"`
	// State is the observed machine state, written by its computelet.
	// +optional
	State InstanceState `json:"state,omitempty"`
	// Migration is the migration its computelet reports: on a target, its
	// endpoint; on a source, the phase of its migration to targetEndpoint.
	// +optional
	Migration *InstanceMigrationStatus `json:"migration,omitempty"`
	// HostCapabilities, HostMigrationGroup and HostDraining are, on a central
	// instance, the broker's reflection of the host the copy is bound to.
	// The lifecycle controller reads the capabilities and the group to decide
	// whether the instance can migrate live, and the group becomes a live
	// target's migrationGroup.
	// +optional
	// +listType=set
	HostCapabilities []string `json:"hostCapabilities,omitempty"`
	// +optional
	HostMigrationGroup string `json:"hostMigrationGroup,omitempty"`
	// HostDraining is informational: it shows central that the host drains.
	// No controller acts on it; a drain reaches the lifecycle controller as
	// the MigrationRequested condition the hostwatch sets on the copy.
	// +optional
	HostDraining bool `json:"hostDraining,omitempty"`
	// HostRef is, on a central instance, the broker's reflection of the host
	// the cell's copy is bound to (its spec.hostRef): the host the reflected
	// facts, hostAddresses above all, are of. It is there from the binding on,
	// while host waits for the host's computelet: a host can be lost before.
	// +optional
	HostRef *HostReference `json:"hostRef,omitempty"`
	// HostAddresses is, on a central instance, the broker's reflection of
	// the bound host's storage-network addresses (Host status.addresses).
	// A Host that is gone keeps its last reflection, as a lost host must
	// stay fenceable. The lifecycle controller copies it into the
	// Fence of the instance's epoch when that host is lost
	// (spec.hostAddresses).
	// +optional
	// +listType=atomic
	HostAddresses []string `json:"hostAddresses,omitempty"`
	// Delegation is, on an assignment, the state of its delegation; absent
	// means Preparing. Central writes it: the instance controller the record of its
	// subjects and Active, the lifecycle controller Revoking and Revoked.
	// +optional
	Delegation *InstanceDelegationStatus `json:"delegation,omitempty"`
	// Execution is, on an assignment, the execution that runs its Machine.
	// On the cell's copy it is the authoritative record, written by the cell's
	// controller manager alone; on the central assignment it is the broker's
	// report of its epoch and host, from which nothing is decided.
	// +optional
	Execution *InstanceExecution `json:"execution,omitempty"`
	// Responsible is, on an assignment, who has its Machine, as its cell knows it:
	// unset in the cell that a live migration goes to, until that has the Machine. It
	// repeats what the record says, and nothing is decided by it.
	// +optional
	Responsible *Responsibility `json:"responsible,omitempty"`
	// EndedHostGeneration is the answer to LabelEndHostGeneration: this
	// generation of the instance's host is over. Nothing starts under it any
	// more, so a Fence may name the host as lost. The hostwatch writes it.
	// +optional
	EndedHostGeneration string `json:"endedHostGeneration,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstance is the realization of one Machine at one epoch on one cell.
type MachineInstance struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MachineInstanceSpec   `json:"spec,omitempty"`
	Status MachineInstanceStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstanceList is a list of MachineInstance objects.
type MachineInstanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []MachineInstance `json:"items"`
}

// InstanceMigration is the migration the lifecycle controller asks of a
// live migration's source, and the attempt a live migration's target
// receives.
type InstanceMigration struct {
	// ReceiveAttemptID is, on a live migration's target, the attempt it
	// receives (the Machine's status.migration.attemptID when the target was
	// created): its PrepareMigration and Promote name it, so its host binds
	// the receive to the attempt. It is set when the target is created, never
	// changes, and stays once the target is promoted.
	// +optional
	ReceiveAttemptID string `json:"receiveAttemptID,omitempty"`
	// TargetEndpoint is the target's endpoint the source migrates to.
	// +optional
	TargetEndpoint string `json:"targetEndpoint,omitempty"`
	// AttemptID is the attempt the source migrates as (the Machine's
	// status.migration.attemptID), handed with targetEndpoint and required
	// with it. It names the attempt in every Migrate and CancelMigration, and
	// is set once per targetEndpoint.
	// +optional
	AttemptID string `json:"attemptID,omitempty"`
	// TargetCell is, on an assignment, the cell of targetEndpoint, for people to see.
	// +optional
	TargetCell string `json:"targetCell,omitempty"`
	// Withdrawn takes targetEndpoint back (a rollback): the source must not
	// start a migration to it, and answers for its attempt in
	// status.migration with what CancelMigration of the attempt returns: a
	// durable Cancelled, Succeeded if the transfer won, CancelRequested while
	// it stops, or the Failed it ended in.
	// +optional
	Withdrawn bool `json:"withdrawn,omitempty"`
	// DurableWrites is, on a live migration's target, what the host of its
	// source said of the transfer (the Machine's
	// status.migration.durableWrites): the target's volumes have every write
	// its guest was told is done, however the source ended. It is set together
	// with the role Active and never changes after that.
	// +optional
	DurableWrites bool `json:"durableWrites,omitempty"`
}

// InstanceMigrationStatus is a migration as an instance's computelet reports it.
type InstanceMigrationStatus struct {
	// Endpoint is, on a target, the endpoint PrepareMigration returned.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// TargetEndpoint is, on a source, the endpoint its machine migrates to.
	// +optional
	TargetEndpoint string `json:"targetEndpoint,omitempty"`
	// AttemptID is, on a source, the attempt the report is of.
	// +optional
	AttemptID string `json:"attemptID,omitempty"`
	// +optional
	Phase InstanceMigrationPhase `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// TransferStarted: the transfer may have handed the machine over. A
	// Failed report with it set does not tell where the machine runs.
	// +optional
	TransferStarted bool `json:"transferStarted,omitempty"`
	// Durable: the host holds this outcome durably as the attempt's last (a
	// tombstone, or a persisted terminal phase): a Cancelled attempt never
	// transfers the machine, and a Failed one without transferStarted never
	// did. Only a durable Cancelled or Failed lets the lifecycle controller
	// roll an attempt back.
	// +optional
	Durable bool `json:"durable,omitempty"`
	// DurableWrites, on a source whose migration Succeeded: every write its
	// guest was told is done is at the storage (the ERI's durable_writes).
	// +optional
	DurableWrites bool `json:"durableWrites,omitempty"`
}
