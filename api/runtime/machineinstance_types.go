// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachineInstanceSpec is the realization of one Machine at one epoch.
type MachineInstanceSpec struct {
	MachineRef MachineReference
	Epoch      int64
	Role       Role
	// Power is the desired power state, copied from the Machine.
	Power Power
	// Class is the machine class resolved when the instance was expanded.
	Class InstanceClass
	// CellSelector restricts the cells the instance may be placed on: it
	// selects over ComputeCell labels.
	CellSelector *metav1.LabelSelector
	// CellRef is the ComputeCell the scheduler placed the instance on, by
	// name and UID: set once (the commit), never changed. A cell recreated
	// under the name is another cell, and inherits nothing.
	CellRef *CellObjectReference
	// PreviousCellRef is the cell the previous epoch's instance was placed
	// on. The scheduler prefers it among the cells that fit.
	PreviousCellRef *CellObjectReference
	// AvoidCells are cells that had no host for the Machine in an earlier attempt
	// to move it, by name: the scheduler takes one of them only if no other cell
	// fits. It goes before PreviousCellRef.
	AvoidCells []string
	// HostRef is the host incarnation the host scheduler bound the instance
	// to: the Host's name and UID. It is set only on a cell copy.
	HostRef *HostReference
	// Migration, on a live migration's source, carries the target's endpoint.
	Migration *InstanceMigration
	// MigrationGroup, on a live migration's target, is the source host's
	// migration group: the host scheduler binds the target only to a host of
	// the same group.
	MigrationGroup string
	// TargetHostRef is the host a migration's hint asks the instance to be
	// bound to.
	TargetHostRef *LocalObjectReference
	// Reservation is set on an instance that only holds a place yet: the next run
	// of a Machine that moves. It has no grants, and nobody acts on it: no
	// provider, and no computelet. It is set when the instance is made, and
	// removed once: the instance then gets its grants, on the host it has.
	Reservation *InstanceReservation
	Interfaces  []InstanceInterface
	// Volumes are the machine's disks, in the Machine's order. The first
	// entry is the boot volume.
	Volumes []InstanceVolume
	// Delegation is the range of Machine epochs an assignment's cell may use:
	// required on role Assignment, forbidden on any other. Immutable.
	Delegation *EpochDelegation
	// AssignmentRef is the assignment an execution belongs to: required on
	// role Execution, forbidden on any other. Immutable.
	AssignmentRef *AssignmentReference
}

// InstanceReservation is what an instance without grants asks of its cell and
// host, taken from the grants of the run before.
type InstanceReservation struct {
	// Interfaces are those of spec.interfaces, by name.
	Interfaces []ReservedInterface
	// Volumes are those of spec.volumes that have an attachment, by name.
	Volumes []ReservedVolume
}

// ReservedInterface is what the NetworkAttachment of an interface will ask for.
type ReservedInterface struct {
	Name            string
	PluginRef       *NetworkPluginReference
	Selectors       []NetworkPluginSelector
	DeviceKinds     []DeviceKind
	AllowedTopology []metav1.LabelSelector
}

// ReservedVolume is what the VolumeAttachment of a volume will ask for.
type ReservedVolume struct {
	Name               string
	StorageProviderRef *StorageProviderReference
	// Driver is the volume driver that a volume plugin of the host has to serve.
	Driver          string
	AllowedTopology []metav1.LabelSelector
}

// InstanceInterface links an interface to its NetworkAttachment.
type InstanceInterface struct {
	Name           string
	AttachmentName string
}

// InstanceVolume links a volume to its VolumeAttachment, or describes host-local scratch.
type InstanceVolume struct {
	Name           string
	AttachmentName string
	EmptyDisk      *EmptyDiskSource
}

// MachineInstanceStatus reports the instance's progress.
type MachineInstanceStatus struct {
	// Host is the host the instance runs on, written by its computelet.
	Host string
	// State is the observed machine state, written by its computelet.
	State InstanceState
	// Migration is the migration its computelet reports: on a target, its
	// endpoint; on a source, the phase of its migration to TargetEndpoint.
	Migration *InstanceMigrationStatus
	// HostCapabilities, HostMigrationGroup and HostDraining are, on a central
	// instance, the broker's reflection of the host the copy is bound to.
	// The lifecycle controller reads the capabilities and the group to decide
	// whether the instance can migrate live, and the group becomes a live
	// target's MigrationGroup.
	HostCapabilities   []string
	HostMigrationGroup string
	// HostDraining is informational: it shows central that the host drains.
	// No controller acts on it; a drain reaches the lifecycle controller as
	// the MigrationRequested condition the hostwatch sets on the copy.
	HostDraining bool
	// HostRef is, on a central instance, the host the cell's copy is bound to,
	// which the reflected host facts are of; set before Host.
	HostRef *HostReference
	// HostAddresses is, on a central instance, the broker's reflection of
	// the bound host's storage-network addresses (Host status.addresses),
	// kept once the Host is gone. The Fence of the instance's epoch
	// fences them when that host is lost.
	HostAddresses []string
	// Delegation is, on an assignment, the state of its delegation; absent
	// means Preparing. Central writes it: the instance controller the record of its
	// subjects and Active, the lifecycle controller Revoking and Revoked.
	Delegation *InstanceDelegationStatus
	// Execution is, on an assignment, the execution that runs its Machine.
	// On the cell's copy it is the authoritative record, written by the cell's
	// controller manager alone; on the central assignment it is the broker's
	// report of its epoch and host, from which nothing is decided.
	Execution *InstanceExecution
	// Responsible is, on an assignment, who has its Machine, as its cell knows it:
	// unset in the cell that a live migration goes to, until that has the Machine. It
	// repeats what the record says, and nothing is decided by it.
	Responsible *Responsibility
	// EndedHostGeneration is the answer to LabelEndHostGeneration: this
	// generation of the instance's host is over. Nothing starts under it any
	// more, so a Fence may name the host as lost. The hostwatch writes it.
	EndedHostGeneration string
	Conditions          []metav1.Condition
}

// HostCapabilityLiveMigration is the host capability, in a central
// instance's status.hostCapabilities, of a host labelled live-migration=true.
const HostCapabilityLiveMigration = "live-migration"

// InstanceMigration is the migration the lifecycle controller asks of a
// live migration's source, and the attempt a live migration's target
// receives.
type InstanceMigration struct {
	// ReceiveAttemptID is, on a live migration's target, the attempt it
	// receives (the Machine's status.migration.attemptID when the target was
	// created): its PrepareMigration and Promote name it, so its host binds
	// the receive to the attempt. It is set when the target is created, never
	// changes, and stays once the target is promoted.
	ReceiveAttemptID string
	// TargetEndpoint is the target's endpoint the source migrates to.
	TargetEndpoint string
	// AttemptID is the attempt the source migrates as (the Machine's
	// status.migration.attemptID), handed with targetEndpoint and required
	// with it. It names the attempt in every Migrate and CancelMigration, and
	// is set once per targetEndpoint.
	AttemptID string
	// TargetCell is, on an assignment, the cell of targetEndpoint, for people to see.
	TargetCell string
	// Withdrawn takes targetEndpoint back (a rollback): the source must not
	// start a migration to it, and answers for its attempt in
	// status.migration with what CancelMigration of the attempt returns: a
	// durable Cancelled, Succeeded if the transfer won, CancelRequested while
	// it stops, or the Failed it ended in.
	Withdrawn bool
	// DurableWrites is, on a live migration's target, what the host of its
	// source said of the transfer (the Machine's
	// status.migration.durableWrites): the target's volumes have every write
	// its guest was told is done, however the source ended. It is set together
	// with the role Active and never changes after that.
	DurableWrites bool
}

// InstanceMigrationStatus is a migration as an instance's computelet reports it.
type InstanceMigrationStatus struct {
	// Endpoint is, on a target, the endpoint PrepareMigration returned.
	Endpoint string
	// TargetEndpoint is, on a source, the endpoint its machine migrates to.
	TargetEndpoint string
	// AttemptID is, on a source, the attempt the report is of.
	AttemptID string
	Phase     InstanceMigrationPhase
	Message   string
	// TransferStarted: the transfer may have handed the machine over. A
	// Failed report with it set does not tell where the machine runs.
	TransferStarted bool
	// Durable: the host holds this outcome durably as the attempt's last (a
	// tombstone, or a persisted terminal phase): a Cancelled attempt never
	// transfers the machine, and a Failed one without transferStarted never
	// did. Only a durable Cancelled or Failed lets the lifecycle controller
	// roll an attempt back.
	Durable bool
	// DurableWrites, on a source whose migration Succeeded: every write its
	// guest was told is done is at the storage (the ERI's durable_writes).
	DurableWrites bool
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstance is the realization of one Machine at one epoch on one cell.
type MachineInstance struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   MachineInstanceSpec
	Status MachineInstanceStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstanceList is a list of MachineInstance objects.
type MachineInstanceList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []MachineInstance
}
