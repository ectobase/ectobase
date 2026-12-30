// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// MachineInstanceSpec says what is to run, and where it was placed.
type MachineInstanceSpec struct {
	MachineRef MachineReference
	Epoch      int64
	Role       Role
	// Power is On or Off, copied from the Machine.
	Power Power
	// EvictionStrategy is, on an assignment, copied from the Machine. With External the
	// cell does not move the VM off a drained host, and shows EvictionRequested instead.
	// It can change at any time.
	EvictionStrategy EvictionStrategy
	// Class is what the MachineClass said when the instance was created.
	Class InstanceClass
	// CellSelector restricts the cells that the instance may be placed on, by the labels
	// of the ComputeCells.
	CellSelector *metav1.LabelSelector
	// CellRef is the ComputeCell that central's scheduler placed the instance on. It is
	// set once and never changes. A cell that is created again under the same name is
	// another cell.
	CellRef *CellObjectReference
	// PreviousCellRef is the cell that the Machine was in before. The scheduler prefers it
	// among the cells that fit.
	PreviousCellRef *CellObjectReference
	// AvoidCells are the names of cells that had no room for the Machine when it was last
	// tried there. The scheduler takes one of them only if no other cell fits, and then
	// the one named first. This comes before previousCellRef.
	AvoidCells []string
	// HostRef is the host that the cell's host scheduler bound the instance to. It is set
	// only in the cell.
	HostRef *HostReference
	// Migration is what the instance has to do in a live migration.
	Migration *InstanceMigration
	// MigrationGroup is, on an instance that is to receive a live migration, the group of
	// the host that the guest leaves (label runtime.ectobase.dev/migration-group). Only a
	// host of the same group takes the instance.
	MigrationGroup string
	// TargetHostRef is a host that an execution prefers. If that has no room, it goes to
	// another one.
	TargetHostRef *LocalObjectReference
	// Reservation is set while the instance only holds a place for a Machine that is to
	// move. It has no grants then, and no provider and no host does anything for it. The
	// field says what its grants will need, so that a cell and a host can be found for it.
	// It is removed once, and the instance then gets its grants.
	Reservation *InstanceReservation
	Interfaces  []InstanceInterface
	// Volumes are the disks of the VM in the Machine's order, each with its
	// VolumeAttachment. The first one is the boot disk.
	Volumes []InstanceVolume
	// Delegation is, on an assignment, the range of epochs that the cell may use. It never
	// changes.
	Delegation *EpochDelegation
	// AssignmentRef is, on an execution, the assignment that it belongs to. It never
	// changes.
	AssignmentRef *AssignmentReference
}

// InstanceReservation says what the grants of an instance will need of its cell and its
// host. It is taken from the grants of the Machine's current epoch.
type InstanceReservation struct {
	// OfflineReason says why a cell looks for a place for an offline move.
	OfflineReason string
	// Interfaces are those of spec.interfaces, by name.
	Interfaces []ReservedInterface
	// Volumes are those of spec.volumes that have a VolumeAttachment, by name.
	Volumes []ReservedVolume
}

// ReservedInterface is what the NetworkAttachment of an interface will need. The fields
// mean what they mean in its spec and status.
type ReservedInterface struct {
	Name            string
	PluginRef       *NetworkPluginReference
	Selectors       []NetworkPluginSelector
	DeviceKinds     []DeviceKind
	AllowedTopology []metav1.LabelSelector
}

// ReservedVolume is what the VolumeAttachment of a volume will need.
type ReservedVolume struct {
	Name               string
	StorageProviderRef *StorageProviderReference
	// Driver is the volume driver that a volume plugin of the host has to support.
	Driver          string
	AllowedTopology []metav1.LabelSelector
}

// InstanceInterface is an interface and its grant.
type InstanceInterface struct {
	Name           string
	AttachmentName string
}

// InstanceVolume is a volume and its grant.
type InstanceVolume struct {
	Name           string
	AttachmentName string
}

// InstanceVolumeStatus is one disk of the VM. volumeUID and epoch say which attachment it
// is about: a volume that comes back has a higher epoch.
type InstanceVolumeStatus struct {
	// Name of the volume in the Machine.
	Name string
	// VolumeUID is the UID of the Volume.
	VolumeUID types.UID
	// Epoch is the epoch of the Volume that this VM has it at.
	Epoch int64
	// Attached is whether the VM has the disk, on or off.
	Attached bool
	// Message says what the disk waits for: to come to the VM, or to leave it.
	Message string
}

// InstanceGuestActivation names hot-plugged devices for which the runtime
// has seen no activation. The host writes it on an execution. The cell
// reports it on the assignment. Neither waits for the guest.
type InstanceGuestActivation struct {
	// ObservedGeneration is the generation of this instance.
	ObservedGeneration int64
	// ExecutionEpoch is the execution that has the devices.
	ExecutionEpoch int64
	// ObservedAt is when the host made the observation. It is stale after
	// five minutes, or when the generation or the execution changes.
	ObservedAt metav1.Time
	// Volumes are the disk attachments.
	Volumes []GuestDevice
	// Interfaces are the network attachments.
	Interfaces []GuestDevice
}

// GuestDevice names a single attachment in an execution. The same device
// name can come back with a different grant, or at a later epoch.
type GuestDevice struct {
	// Name is the name of the disk or interface in the Machine.
	Name string
	// GrantUID is the UID of the assignment's grant in central.
	GrantUID types.UID
	// Epoch is the epoch of the execution's grant.
	Epoch int64
}

// MachineInstanceStatus is how far the instance is. In the cell the computelet, the host
// scheduler and the cell controller manager write it. In central most of it is what the
// agent of the cell reports.
type MachineInstanceStatus struct {
	// Host is the name of the host that the VM runs on. The computelet of that host writes
	// it.
	Host string
	// State is what the VM does. The computelet writes it.
	State InstanceState
	// Volumes are the disks of the VM as its host knows them: those of spec.volumes, and
	// those that are not there any more and that the host still has. The computelet writes it.
	Volumes []InstanceVolumeStatus
	// GuestActivationPending reports a guest driver that may have missed a
	// device. It says nothing about readiness or the right to remove it.
	GuestActivationPending *InstanceGuestActivation
	// Migration is what the host reports of a live migration.
	Migration *InstanceMigrationStatus
	// HostCapabilities are, in central, what the host of the instance is capable of:
	// live-migration, or nothing. Together with hostMigrationGroup they decide whether the
	// Machine can migrate live to another cell.
	HostCapabilities   []string
	HostMigrationGroup string
	// HostDraining is, in central, whether that host is drained. It is there to be seen,
	// and nothing acts on it: the cell moves the VM by itself, and asks central only if it
	// has no place for it.
	HostDraining bool
	// HostRef is, in central, the host that the cell bound the instance to. It is there
	// from the binding on, before the VM runs.
	HostRef *HostReference
	// HostAddresses are, in central, the storage addresses of that host. They stay after
	// the Host is gone, so that central can still have a lost host cut off by them.
	HostAddresses []string
	// Delegation is, on an assignment, the state of its delegation. Absent means
	// Preparing. Central writes it.
	Delegation *InstanceDelegationStatus
	// Execution is, on an assignment, the run of the VM in the cell. In the cell it is the
	// record that the cell decides by. In central it is a report, by which nothing is
	// decided but what becomes of a Machine that the cell gives back or that moves between
	// cells.
	Execution *InstanceExecution
	// Responsible is, on an assignment, who has the Machine, as its cell knows it. It is
	// there to be seen, and nothing is decided by it.
	//
	// It is not set in a cell that a live migration goes to, until that cell has the
	// Machine.
	Responsible *Responsibility
	Conditions  []metav1.Condition
}

// HostCapabilityLiveMigration, in status.hostCapabilities of an instance in central, says
// that its host supports live migration.
const HostCapabilityLiveMigration = "live-migration"

// InstanceMigration is what an instance has to do in a live migration.
type InstanceMigration struct {
	// ReceiveAttemptID is, on the instance that receives the guest, the attempt that it
	// takes part in. It is set when the instance is created and never changes.
	ReceiveAttemptID string
	// TargetEndpoint is, on the instance that the guest leaves, where its host sends the
	// guest.
	TargetEndpoint string
	// AttemptID names the attempt that targetEndpoint belongs to. Both are set together.
	AttemptID string
	// TargetCell is, on an assignment, the cell that targetEndpoint is in. It is there to
	// be seen.
	TargetCell string
	// Withdrawn calls the attempt off. The host does not start it any more, or stops it,
	// and says in status.migration what became of it: Cancelled, or Succeeded if the guest
	// had already left.
	Withdrawn bool
	// DurableWrites is, on the instance that received the guest, the word of the host that
	// the guest left: every write that the guest was told is done is in the volumes. It is
	// set when the instance becomes the execution, and never changes after that.
	DurableWrites bool
}

// InstanceMigrationStatus is what a host reports of a live migration.
type InstanceMigrationStatus struct {
	// Endpoint is, on the receiving instance, where its host waits for the guest.
	Endpoint string
	// TargetEndpoint is, on the instance that the guest leaves, where it goes to.
	TargetEndpoint string
	// AttemptID is, on the instance that the guest leaves, the attempt that the report is
	// about.
	AttemptID string
	Phase     InstanceMigrationPhase
	Message   string
	// TransferStarted: the guest may have left. If the phase is Failed too, this host does
	// not know where the guest is.
	TransferStarted bool
	// Durable: the host has this outcome on its disk as the final one. A Cancelled attempt
	// then never sends the guest, and a Failed one without transferStarted never did. An
	// attempt is given up only on such a report.
	Durable bool
	// DurableWrites, with the phase Succeeded: every write that the guest was told is done
	// is in the volumes.
	DurableWrites bool
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstance is what becomes of a Machine at one epoch.
//
// Central makes an assignment for each cell that a Machine is given to, and the cell agent
// copies it into that cell. There the cell makes an execution for each run of the VM.
// spec.role says which of them an instance is.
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
