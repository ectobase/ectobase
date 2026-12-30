// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// MachineInstanceSpec says what is to run, and where it was placed.
type MachineInstanceSpec struct {
	// MachineRef is the Machine.
	MachineRef MachineReference `json:"machineRef"`
	// Epoch is the Machine's epoch that the instance is for. Of two instances of a Machine
	// the one with the higher epoch is the later one.
	Epoch int64 `json:"epoch"`
	// Role is Assignment, Execution, MigrationTarget or Reservation.
	Role Role `json:"role"`
	// Power is On or Off, copied from the Machine.
	// +optional
	Power Power `json:"power,omitempty"`
	// EvictionStrategy is, on an assignment, copied from the Machine. With External the
	// cell does not move the VM off a drained host, and shows EvictionRequested instead.
	// It can change at any time.
	// +optional
	EvictionStrategy EvictionStrategy `json:"evictionStrategy,omitempty"`
	// Class is what the MachineClass said when the instance was created.
	Class InstanceClass `json:"class"`
	// CellSelector restricts the cells that the instance may be placed on, by the labels
	// of the ComputeCells.
	// +optional
	CellSelector *metav1.LabelSelector `json:"cellSelector,omitempty"`
	// CellRef is the ComputeCell that central's scheduler placed the instance on. It is
	// set once and never changes. A cell that is created again under the same name is
	// another cell.
	// +optional
	CellRef *CellObjectReference `json:"cellRef,omitempty"`
	// PreviousCellRef is the cell that the Machine was in before. The scheduler prefers it
	// among the cells that fit.
	// +optional
	PreviousCellRef *CellObjectReference `json:"previousCellRef,omitempty"`
	// AvoidCells are the names of cells that had no room for the Machine when it was last
	// tried there. The scheduler takes one of them only if no other cell fits, and then
	// the one named first. This comes before previousCellRef.
	// +optional
	// +listType=atomic
	AvoidCells []string `json:"avoidCells,omitempty"`
	// HostRef is the host that the cell's host scheduler bound the instance to. It is set
	// only in the cell.
	// +optional
	HostRef *HostReference `json:"hostRef,omitempty"`
	// Migration is what the instance has to do in a live migration.
	// +optional
	Migration *InstanceMigration `json:"migration,omitempty"`
	// MigrationGroup is, on an instance that is to receive a live migration, the group of
	// the host that the guest leaves (label runtime.ectobase.dev/migration-group). Only a
	// host of the same group takes the instance.
	// +optional
	MigrationGroup string `json:"migrationGroup,omitempty"`
	// TargetHostRef is a host that an execution prefers. If that has no room, it goes to
	// another one.
	// +optional
	TargetHostRef *LocalObjectReference `json:"targetHostRef,omitempty"`
	// Reservation is set while the instance only holds a place for a Machine that is to
	// move. It has no grants then, and no provider and no host does anything for it. The
	// field says what its grants will need, so that a cell and a host can be found for it.
	// It is removed once, and the instance then gets its grants.
	// +optional
	Reservation *InstanceReservation `json:"reservation,omitempty"`
	// Interfaces of the VM, each with its NetworkAttachment.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []InstanceInterface `json:"interfaces,omitempty"`
	// Volumes are the disks of the VM in the Machine's order, each with its
	// VolumeAttachment. The first one is the boot disk.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []InstanceVolume `json:"volumes,omitempty"`
	// Delegation is, on an assignment, the range of epochs that the cell may use. It never
	// changes.
	// +optional
	Delegation *EpochDelegation `json:"delegation,omitempty"`
	// AssignmentRef is, on an execution, the assignment that it belongs to. It never
	// changes.
	// +optional
	AssignmentRef *AssignmentReference `json:"assignmentRef,omitempty"`
}

// InstanceReservation says what the grants of an instance will need of its cell and its
// host. It is taken from the grants of the Machine's current epoch.
type InstanceReservation struct {
	// OfflineReason says why a cell looks for a place for an offline move.
	// Only on an Execution. It does not affect placement.
	// +optional
	OfflineReason string `json:"offlineReason,omitempty"`
	// Interfaces are those of spec.interfaces, by name.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []ReservedInterface `json:"interfaces,omitempty"`
	// Volumes are those of spec.volumes that have a VolumeAttachment, by name.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []ReservedVolume `json:"volumes,omitempty"`
}

// ReservedInterface is what the NetworkAttachment of an interface will need. The fields
// mean what they mean in its spec and status.
type ReservedInterface struct {
	// Name of the interface.
	Name string `json:"name"`
	// PluginRef is the NetworkPlugin that has to serve it.
	// +optional
	PluginRef *NetworkPluginReference `json:"pluginRef,omitempty"`
	// Selectors are conditions that the plugin on the host has to meet.
	// +optional
	// +listType=atomic
	Selectors []NetworkPluginSelector `json:"selectors,omitempty"`
	// DeviceKinds are the kinds of device that are allowed. Empty allows any.
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
	// AllowedTopology are the cells in which the provider can serve it.
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
}

// ReservedVolume is what the VolumeAttachment of a volume will need.
type ReservedVolume struct {
	// Name of the volume in the Machine.
	Name string `json:"name"`
	// StorageProviderRef is the VolumePool that has to serve it.
	// +optional
	StorageProviderRef *StorageProviderReference `json:"storageProviderRef,omitempty"`
	// Driver is the volume driver that a volume plugin of the host has to support.
	// +optional
	Driver string `json:"driver,omitempty"`
	// AllowedTopology are the cells in which the provider can serve it.
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
}

// InstanceInterface is an interface and its grant.
type InstanceInterface struct {
	// Name of the interface in the Machine.
	Name string `json:"name"`
	// AttachmentName is the name of its NetworkAttachment.
	AttachmentName string `json:"attachmentName"`
}

// InstanceVolume is a volume and its grant.
type InstanceVolume struct {
	// Name of the volume in the Machine.
	Name string `json:"name"`
	// AttachmentName is the name of its VolumeAttachment.
	AttachmentName string `json:"attachmentName"`
}

// InstanceVolumeStatus is one disk of the VM. volumeUID and epoch say which attachment it
// is about: a volume that comes back has a higher epoch.
type InstanceVolumeStatus struct {
	// Name of the volume in the Machine.
	Name string `json:"name"`
	// VolumeUID is the UID of the Volume.
	VolumeUID types.UID `json:"volumeUID"`
	// Epoch is the epoch of the Volume that this VM has it at.
	Epoch int64 `json:"epoch"`
	// Attached is whether the VM has the disk, on or off.
	Attached bool `json:"attached"`
	// Message says what the disk waits for: to come to the VM, or to leave it.
	// +optional
	Message string `json:"message,omitempty"`
}

// InstanceGuestActivation names hot-plugged devices for which the runtime
// has seen no activation. The host writes it on an execution. The cell
// reports it on the assignment. Neither waits for the guest.
type InstanceGuestActivation struct {
	// ObservedGeneration is the generation of this instance.
	ObservedGeneration int64 `json:"observedGeneration"`
	// ExecutionEpoch is the execution that has the devices.
	ExecutionEpoch int64 `json:"executionEpoch"`
	// ObservedAt is when the host made the observation. It is stale after
	// five minutes, or when the generation or the execution changes.
	ObservedAt metav1.Time `json:"observedAt"`
	// Volumes are the disk attachments.
	// +optional
	// +listType=atomic
	Volumes []GuestDevice `json:"volumes,omitempty"`
	// Interfaces are the network attachments.
	// +optional
	// +listType=atomic
	Interfaces []GuestDevice `json:"interfaces,omitempty"`
}

// GuestDevice names a single attachment in an execution. The same device
// name can come back with a different grant, or at a later epoch.
type GuestDevice struct {
	// Name is the name of the disk or interface in the Machine.
	Name string `json:"name"`
	// GrantUID is the UID of the assignment's grant in central.
	GrantUID types.UID `json:"grantUID"`
	// Epoch is the epoch of the execution's grant.
	Epoch int64 `json:"epoch"`
}

// MachineInstanceStatus is how far the instance is. In the cell the computelet, the host
// scheduler and the cell controller manager write it. In central most of it is what the
// agent of the cell reports.
type MachineInstanceStatus struct {
	// Host is the name of the host that the VM runs on. The computelet of that host writes
	// it.
	// +optional
	Host string `json:"host,omitempty"`
	// State is what the VM does. The computelet writes it.
	// +optional
	State InstanceState `json:"state,omitempty"`
	// Volumes are the disks of the VM as its host knows them: those of spec.volumes, and
	// those that are not there any more and that the host still has. The computelet writes it.
	// +optional
	// +listType=atomic
	Volumes []InstanceVolumeStatus `json:"volumes,omitempty"`
	// GuestActivationPending reports a guest driver that may have missed a
	// device. It says nothing about readiness or the right to remove it.
	// +optional
	GuestActivationPending *InstanceGuestActivation `json:"guestActivationPending,omitempty"`
	// Migration is what the host reports of a live migration.
	// +optional
	Migration *InstanceMigrationStatus `json:"migration,omitempty"`
	// HostCapabilities are, in central, what the host of the instance is capable of:
	// live-migration, or nothing. Together with hostMigrationGroup they decide whether the
	// Machine can migrate live to another cell.
	// +optional
	// +listType=set
	HostCapabilities []string `json:"hostCapabilities,omitempty"`
	// HostMigrationGroup is, in central, the migration group of that host.
	// +optional
	HostMigrationGroup string `json:"hostMigrationGroup,omitempty"`
	// HostDraining is, in central, whether that host is drained. It is there to be seen,
	// and nothing acts on it: the cell moves the VM by itself, and asks central only if it
	// has no place for it.
	// +optional
	HostDraining bool `json:"hostDraining,omitempty"`
	// HostRef is, in central, the host that the cell bound the instance to. It is there
	// from the binding on, before the VM runs.
	// +optional
	HostRef *HostReference `json:"hostRef,omitempty"`
	// HostAddresses are, in central, the storage addresses of that host. They stay after
	// the Host is gone, so that central can still have a lost host cut off by them.
	// +optional
	// +listType=atomic
	HostAddresses []string `json:"hostAddresses,omitempty"`
	// Delegation is, on an assignment, the state of its delegation. Absent means
	// Preparing. Central writes it.
	// +optional
	Delegation *InstanceDelegationStatus `json:"delegation,omitempty"`
	// Execution is, on an assignment, the run of the VM in the cell. In the cell it is the
	// record that the cell decides by. In central it is a report, by which nothing is
	// decided but what becomes of a Machine that the cell gives back or that moves between
	// cells.
	// +optional
	Execution *InstanceExecution `json:"execution,omitempty"`
	// Responsible is, on an assignment, who has the Machine, as its cell knows it. It is
	// there to be seen, and nothing is decided by it.
	//
	// It is not set in a cell that a live migration goes to, until that cell has the
	// Machine.
	// +optional
	Responsible *Responsibility `json:"responsible,omitempty"`
	// Conditions of the instance. Ready says whether the VM does what it should.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstance is what becomes of a Machine at one epoch.
//
// Central makes an assignment for each cell that a Machine is given to, and the cell agent
// copies it into that cell. There the cell makes an execution for each run of the VM.
// spec.role says which of them an instance is.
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

// InstanceMigration is what an instance has to do in a live migration.
type InstanceMigration struct {
	// ReceiveAttemptID is, on the instance that receives the guest, the attempt that it
	// takes part in. It is set when the instance is created and never changes.
	// +optional
	ReceiveAttemptID string `json:"receiveAttemptID,omitempty"`
	// TargetEndpoint is, on the instance that the guest leaves, where its host sends the
	// guest.
	// +optional
	TargetEndpoint string `json:"targetEndpoint,omitempty"`
	// AttemptID names the attempt that targetEndpoint belongs to. Both are set together.
	// +optional
	AttemptID string `json:"attemptID,omitempty"`
	// TargetCell is, on an assignment, the cell that targetEndpoint is in. It is there to
	// be seen.
	// +optional
	TargetCell string `json:"targetCell,omitempty"`
	// Withdrawn calls the attempt off. The host does not start it any more, or stops it,
	// and says in status.migration what became of it: Cancelled, or Succeeded if the guest
	// had already left.
	// +optional
	Withdrawn bool `json:"withdrawn,omitempty"`
	// DurableWrites is, on the instance that received the guest, the word of the host that
	// the guest left: every write that the guest was told is done is in the volumes. It is
	// set when the instance becomes the execution, and never changes after that.
	// +optional
	DurableWrites bool `json:"durableWrites,omitempty"`
}

// InstanceMigrationStatus is what a host reports of a live migration.
type InstanceMigrationStatus struct {
	// Endpoint is, on the receiving instance, where its host waits for the guest.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// TargetEndpoint is, on the instance that the guest leaves, where it goes to.
	// +optional
	TargetEndpoint string `json:"targetEndpoint,omitempty"`
	// AttemptID is, on the instance that the guest leaves, the attempt that the report is
	// about.
	// +optional
	AttemptID string `json:"attemptID,omitempty"`
	// Phase is how far the attempt is, on the instance that the guest leaves.
	// +optional
	Phase InstanceMigrationPhase `json:"phase,omitempty"`
	// Message says why the attempt failed or cannot begin.
	// +optional
	Message string `json:"message,omitempty"`
	// TransferStarted: the guest may have left. If the phase is Failed too, this host does
	// not know where the guest is.
	// +optional
	TransferStarted bool `json:"transferStarted,omitempty"`
	// Durable: the host has this outcome on its disk as the final one. A Cancelled attempt
	// then never sends the guest, and a Failed one without transferStarted never did. An
	// attempt is given up only on such a report.
	// +optional
	Durable bool `json:"durable,omitempty"`
	// DurableWrites, with the phase Succeeded: every write that the guest was told is done
	// is in the volumes.
	// +optional
	DurableWrites bool `json:"durableWrites,omitempty"`
}
