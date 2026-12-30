// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Power is whether a VM is to run.
type Power string

const (
	// PowerOn: the VM is to run.
	PowerOn Power = "On"
	// PowerOff: the VM is to be shut down. The Machine keeps its cell, its volumes and its
	// interfaces.
	PowerOff Power = "Off"
)

// EvictionStrategy says who moves a Machine off a host or a cell that is drained.
type EvictionStrategy string

// EvictionStrategyExternal: a controller outside of ectobase does. The Machine's condition
// EvictionRequested tells it when.
const EvictionStrategyExternal EvictionStrategy = "External"

// MachineSpec is what a user asks for.
type MachineSpec struct {
	// Power is whether the VM is to run. Empty means On.
	// +optional
	Power Power `json:"power,omitempty" protobuf:"bytes,1,opt,name=power,casttype=Power"`
	// MachineClassRef names the MachineClass, which sets the cpu and memory of the VM.
	MachineClassRef LocalObjectReference `json:"machineClassRef"`
	// CellSelector restricts the cells that the Machine may be given to, by the labels of
	// the ComputeCells. Empty allows every cell.
	// +optional
	CellSelector *metav1.LabelSelector `json:"cellSelector,omitempty"`
	// Interfaces are the network interfaces of the VM.
	//
	// One that is added is plugged into a running VM. If the machine runtime of its host
	// cannot do that, it arrives with the next power cycle. Until the VM has it, it does
	// not migrate live, only offline.
	//
	// One that is removed is unplugged from a running VM, and then taken off the network.
	// It can be added again under the same name.
	// If the guest does not let go of the card, the interface is off the network after
	// about 10 seconds all the same, and the VM does not migrate live until the card is out.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []MachineInterface `json:"interfaces,omitempty"`
	// Volumes are the disks of the VM, at least one. Each names a Volume in the Machine's
	// namespace.
	//
	// The VM boots from the first one. That one cannot be removed, replaced or moved to
	// another position.
	//
	// The others can be added and removed. A running VM loses a removed disk at once, and
	// gets an added one at once too, or with its next power cycle if the machine runtime
	// of its host cannot plug it.
	// status.volumes says which ones it has.
	//
	// A Machine has at most 28 volumes and interfaces together.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []MachineVolume `json:"volumes,omitempty"`
	// EvictionStrategy says who moves the Machine when its host or its cell is drained.
	// Empty: when its host is drained, ectobase moves it. When its cell is drained, it
	// stays until somebody reschedules or deletes it.
	//
	// External: in both cases the Machine runs on and shows EvictionRequested. Its own
	// controller makes a replacement and deletes it, and the drain waits for that. Such a
	// Machine is never moved live. An operator can still have it moved with the annotation
	// compute.ectobase.dev/reschedule.
	//
	// It has no effect on what follows the loss of a host or a cell. It can be changed at
	// any time.
	// +optional
	EvictionStrategy EvictionStrategy `json:"evictionStrategy,omitempty"`
}

// MachineInterface is one network interface of a Machine.
type MachineInterface struct {
	// Name of the interface, unique in the Machine. The provider knows the interface by
	// it, so it keeps its address through every move.
	Name string `json:"name"`
	// Attachment says which network it joins, and through which provider.
	Attachment NetworkAttachmentSource `json:"attachment"`
}

// NetworkAttachmentSource says which network an interface joins. Ref is for the network
// provider alone: ectobase hands it on and does not read the object.
type NetworkAttachmentSource struct {
	// ClassName names the NetworkAttachmentClass, which selects the network provider.
	ClassName string `json:"className"`
	// Ref names an object of the network provider in the Machine's namespace, a network
	// for example. What can be set for an interface is in the provider's objects.
	//
	// A VM that runs keeps the network that it has. Another one comes with its next offline
	// move, and the Machine says NetworkChangePending until then.
	// +optional
	Ref *TypedObjectReference `json:"ref,omitempty"`
}

// TypedObjectReference names an object of any API group in the same namespace.
type TypedObjectReference struct {
	// APIGroup is the object's API group, without a version. Empty is the core group.
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	// Kind of the object.
	Kind string `json:"kind"`
	// Name of the object.
	Name string `json:"name"`
}

// MachineVolume is one disk of a Machine. A local disk that is lost with each run of the
// VM is one too, of a VolumeClass for that.
type MachineVolume struct {
	// Name of the disk, unique in the Machine.
	Name string `json:"name"`
	// VolumeRef names the Volume.
	VolumeRef LocalObjectReference `json:"volumeRef"`
	// VolumeUID is the UID of the Volume that is meant, from its metadata.uid. A Volume of
	// that name with another UID, such as one that was deleted and made again, counts as one
	// that is not there, and the Machine says VolumeUIDMismatch. Without this the Machine
	// takes whichever Volume has the name. It can be set, changed and removed, but for the
	// boot volume, whose entry is fixed.
	// +optional
	VolumeUID types.UID `json:"volumeUID,omitempty"`
}

// LocalObjectReference names an object in the same namespace.
type LocalObjectReference struct {
	// Name of the object.
	Name string `json:"name"`
}

// MachineState is what the VM of a Machine does, as its host reported it last.
type MachineState string

const (
	// MachineStatePending: the VM has not started yet, or its host has not reported it.
	MachineStatePending MachineState = "Pending"
	// MachineStateRunning: the hypervisor runs the VM.
	MachineStateRunning MachineState = "Running"
	// MachineStateStopped: the VM is powered off.
	MachineStateStopped MachineState = "Stopped"
	// MachineStateTerminated: the VM ended without an order to. It is started again at the
	// next epoch.
	MachineStateTerminated MachineState = "Terminated"
	// MachineStatePaused: the guest stands still since a live migration failed. Its host
	// gets it to run again.
	MachineStatePaused MachineState = "Paused"
)

// MigrationMode is how a Machine moves to another host.
type MigrationMode string

const (
	// MigrationModeLive moves the running VM with its memory.
	MigrationModeLive MigrationMode = "Live"
	// MigrationModeOffline stops the VM, waits until its host has let go of it, and boots
	// it at the new place.
	MigrationModeOffline MigrationMode = "Offline"
	// MigrationModeAuto is Live where that is possible, and Offline otherwise. It is only
	// asked for, and never the mode of an attempt.
	MigrationModeAuto MigrationMode = "Auto"
)

// MigrationPhase is how far a migration attempt got.
type MigrationPhase string

const (
	// MigrationPhasePreparing: a place at the target is looked for. For a live move its
	// grants are made ready too.
	MigrationPhasePreparing MigrationPhase = "Preparing"
	// MigrationPhaseMigrating: live only. The source has the address of the target, and
	// sends the guest.
	MigrationPhaseMigrating MigrationPhase = "Migrating"
	// MigrationPhaseSwitchingOver: the Machine moves on to its next epoch, which is to
	// run.
	MigrationPhaseSwitchingOver MigrationPhase = "SwitchingOver"
	// MigrationPhaseRollingBack: the attempt is given up, and what it reserved is let go.
	// The source keeps the VM.
	MigrationPhaseRollingBack MigrationPhase = "RollingBack"
	// MigrationPhaseStopping: offline only. The guest is stopped, and then its host lets
	// go of it. It is cut off by a Fence only if the host does not do so, or is not sure
	// of the last writes.
	MigrationPhaseStopping MigrationPhase = "Stopping"
)

// MigrationTrigger is what asked for a migration.
type MigrationTrigger string

const (
	// MigrationTriggerManual: the annotation compute.ectobase.dev/migrate or
	// compute.ectobase.dev/reschedule.
	MigrationTriggerManual MigrationTrigger = "Manual"
	// MigrationTriggerDrain: the Machine has to leave its host, and its cell has no other
	// place for it.
	MigrationTriggerDrain MigrationTrigger = "Drain"
)

// MachineMigrationStatus is the state of a Machine's migration. An attempt is in progress
// while phase is set.
//
// When it ends, targetEpoch, phase, mode, offlineReason, trigger, sourceCell, sourceHost,
// startTime, message, attemptID and handedOff are cleared. The others stay, for the next
// attempt.
type MachineMigrationStatus struct {
	// TargetEpoch is the epoch that holds the Machine's place at the target. It is above
	// status.epoch. The Machine never runs at it: its next range begins above it.
	// +optional
	TargetEpoch int64 `json:"targetEpoch,omitempty"`
	// Phase is how far the attempt got. Empty while there is none.
	// +optional
	Phase MigrationPhase `json:"phase,omitempty"`
	// Mode is the mode the attempt runs in, chosen when it started.
	// +optional
	Mode MigrationMode `json:"mode,omitempty"`
	// OfflineReason is why an attempt that was asked for in Auto runs Offline: what
	// refuses Live, that the VM is off, or an earlier live attempt that failed.
	// +optional
	OfflineReason string `json:"offlineReason,omitempty"`
	// Trigger is what asked for the attempt.
	// +optional
	Trigger MigrationTrigger `json:"trigger,omitempty"`
	// SourceCell is the cell that the Machine leaves.
	// +optional
	SourceCell string `json:"sourceCell,omitempty"`
	// SourceHost is the host that the Machine leaves.
	// +optional
	SourceHost string `json:"sourceHost,omitempty"`
	// StartTime is when the attempt started.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// Message says what the attempt waits for, or why it is given up. It stays after a live
	// attempt that failed.
	// +optional
	Message string `json:"message,omitempty"`
	// AttemptID names a live attempt: a UUID that is never used again. What the hosts
	// report of the migration names it too.
	// +optional
	AttemptID string `json:"attemptID,omitempty"`
	// HandedOff is the address of the target that a live attempt gave to its source. It is
	// recorded before the source gets it.
	//
	// From then on the guest may have moved, whatever else is known. So an attempt that is
	// given up with it set keeps the target until the source says for certain that the
	// guest stayed.
	// +optional
	HandedOff string `json:"handedOff,omitempty"`

	// LastAttemptEpoch is the highest epoch that the latest attempt took. For a live one
	// it is the end of the range that was prepared for the target. No later attempt and no
	// recovery takes an epoch at or below it.
	// +optional
	LastAttemptEpoch int64 `json:"lastAttemptEpoch,omitempty"`
	// SourceEpoch is the epoch that liveAttempts, targetTimedOut and unplaced are about.
	// +optional
	SourceEpoch int64 `json:"sourceEpoch,omitempty"`
	// LiveAttempts counts the live attempts from sourceEpoch whose transfer failed.
	// +optional
	LiveAttempts int32 `json:"liveAttempts,omitempty"`
	// TargetTimedOut is set once a live attempt from sourceEpoch was given up because no
	// host got ready to receive the guest in time.
	// +optional
	TargetTimedOut bool `json:"targetTimedOut,omitempty"`
	// Unplaced is set once an attempt from sourceEpoch was given up because there was no
	// place for the Machine. It goes once nothing asks for a migration any more.
	// +optional
	Unplaced *MigrationUnplaced `json:"unplaced,omitempty"`
	// EndTime is when the latest attempt ended.
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`
}

// MigrationUnplaced is what is kept of attempts that found no place.
type MigrationUnplaced struct {
	// Since is when the first of these attempts started.
	Since metav1.Time `json:"since"`
	// AvoidCells are the cells that had no host for the Machine. The next attempt goes to
	// another cell if one fits. The list begins anew once a cell in it is tried again
	// without success.
	// +optional
	// +listType=atomic
	AvoidCells []string `json:"avoidCells,omitempty"`
}

// MachineRecoveryRecord is when a Machine was last recovered.
type MachineRecoveryRecord struct {
	// EndedAt is when the epoch that was recovered ended: when its Fence was made, or when
	// it was released.
	EndedAt metav1.Time `json:"endedAt"`
	// AdvancedAt is when the Machine moved to the next epoch.
	AdvancedAt metav1.Time `json:"advancedAt"`
}

// MachineReschedule is the value of the annotation compute.ectobase.dev/reschedule that
// central saw last, and what it asks for.
type MachineReschedule struct {
	// Value is the annotation's value. The same value asks for nothing again.
	Value string `json:"value"`
	// Epoch is the epoch that ran in the cell when central saw the value. Once another one
	// runs the value is used up, whatever moved the Machine. 0: nothing ran then, so the
	// next place is a new one anyway.
	Epoch int64 `json:"epoch"`
	// WhileHeld is set if the Machine's host was lost and its cell held every recovery
	// back (HostsLost) when central saw the value, and that is still so. Only then is the
	// value the order to cut that host off. Otherwise it asks for a migration.
	// +optional
	WhileHeld bool `json:"whileHeld,omitempty"`
}

// MachineStatus is what became of the request.
type MachineStatus struct {
	// State is what the VM does, as its host reported it last.
	// +optional
	State MachineState `json:"state,omitempty" protobuf:"bytes,1,opt,name=state,casttype=MachineState"`
	// Host is the name of the host that the VM runs on, in the Machine's cell.
	// +optional
	Host string `json:"host,omitempty"`
	// Epoch is the epoch of the Machine's current assignment. 0: there is none yet. The
	// runs in the cell have the epochs above it, up to delegatedUpToEpoch.
	// +optional
	Epoch int64 `json:"epoch,omitempty"`
	// DelegatedUpToEpoch is the last epoch of the range that the cell got with the
	// assignment: epoch+1000. It never goes down, and the next assignment begins above it.
	// +optional
	DelegatedUpToEpoch int64 `json:"delegatedUpToEpoch,omitempty"`
	// InterfacesUpToEpoch is the end of the last range of epochs that an interface got which
	// was added after the assignment was made. The others have the Machine's epochs. It never
	// goes down, and the next assignment, and the next such interface, begins above it.
	// +optional
	InterfacesUpToEpoch int64 `json:"interfacesUpToEpoch,omitempty"`
	// ExecutionEpoch is the epoch at which the VM runs, as its cell reported it last.
	// Nothing is decided by it.
	// +optional
	ExecutionEpoch int64 `json:"executionEpoch,omitempty"`
	// Responsible is who has the Machine: central, or its cell. It shows what the cells
	// reported last, and nothing is decided by it.
	// +optional
	Responsible *MachineResponsibility `json:"responsible,omitempty"`
	// Migration is the state of the Machine's migration, as far as central leads it. It is
	// absent until the Machine is first asked to migrate.
	// +optional
	Migration *MachineMigrationStatus `json:"migration,omitempty"`
	// LastRecovery is when central last recovered the Machine. The next recovery waits
	// longer if it follows soon. It also counts if the cell gave the Machine back because
	// it had no host for it. A migration does not count.
	// +optional
	LastRecovery *MachineRecoveryRecord `json:"lastRecovery,omitempty"`
	// Reschedule is the last value of the annotation compute.ectobase.dev/reschedule that
	// central took note of.
	// +optional
	Reschedule *MachineReschedule `json:"reschedule,omitempty"`
	// Volumes are the disks of the VM, as its host reported them last: each of
	// spec.volumes, and those that were removed there and that its host still has.
	// +optional
	// +listType=atomic
	Volumes []MachineVolumeStatus `json:"volumes,omitempty"`
	// GuestActivationPending is the host's last hint about a guest driver.
	// An absent report says nothing about the guest.
	// +optional
	GuestActivationPending *MachineGuestActivation `json:"guestActivationPending,omitempty"`
	// Conditions say what the Machine waits for, and what central does with it.
	// VolumesReady, DelegationReady and LocalEpochsAvailable are there as a rule.
	// NetworkReady, HostScheduled, InstanceReady, VolumesAuthorized, EvictionRequested,
	// NetworkChangePending and LiveMigratable are there only while there is something to
	// say, and Migration and Recovery once there was one.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// MachineGuestActivation names devices plugged into a running VM for which
// its host has seen no guest driver activation. The guest might already use
// them. This is advice only. It never changes whether the VM has the disk.
type MachineGuestActivation struct {
	// ObservedGeneration is the generation of the Machine.
	ObservedGeneration int64 `json:"observedGeneration"`
	// ExecutionEpoch is the execution the guest ran in.
	ExecutionEpoch int64 `json:"executionEpoch"`
	// ObservedAt is when the host made the observation. It is stale after
	// five minutes, or when the generation or the execution changes.
	ObservedAt metav1.Time `json:"observedAt"`
	// Volumes are the names of disks in spec.volumes.
	// +optional
	// +listType=atomic
	Volumes []string `json:"volumes,omitempty"`
	// Interfaces are the names of cards in spec.interfaces.
	// +optional
	// +listType=atomic
	Interfaces []string `json:"interfaces,omitempty"`
}

// MachineVolumeStatus is one disk of a Machine, and whether the VM has it.
//
// It is about the present attachment: a disk that was removed and comes back starts anew with
// attached false.
type MachineVolumeStatus struct {
	// Name of the disk in the Machine.
	Name string `json:"name"`
	// VolumeUID is the UID of its Volume. It is empty until the Machine has the Volume.
	// +optional
	VolumeUID types.UID `json:"volumeUID,omitempty"`
	// Serial is the serial number that the guest sees: the first 20 characters of
	// volumeUID. On Linux the disk is /dev/disk/by-id/virtio-<serial>.
	// +optional
	Serial string `json:"serial,omitempty"`
	// Attached is whether the VM has the disk, on or off. Whether its guest uses it, only
	// the guest knows.
	Attached bool `json:"attached"`
	// Message says what the disk waits for: to come to the VM, or to leave it.
	// +optional
	Message string `json:"message,omitempty"`
}

// MachineResponsibility says who has a Machine: who may start it, and recovers it.
type MachineResponsibility struct {
	// Name is the cell, or "central"; empty while the Machine changes hands.
	// +optional
	Name string `json:"name,omitempty"`
	// MovingTo is the cell that the Machine goes to, while it changes hands.
	// +optional
	MovingTo string `json:"movingTo,omitempty"`
	// SinceEpoch is the first epoch that the one responsible may run.
	// +optional
	SinceEpoch int64 `json:"sinceEpoch,omitempty"`
	// Since is when that began.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Machine is a virtual machine that a user asks for.
type Machine struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`

	Spec   MachineSpec   `json:"spec,omitempty" protobuf:"bytes,2,opt,name=spec"`
	Status MachineStatus `json:"status,omitempty" protobuf:"bytes,3,opt,name=status"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineList is a list of Machine objects.
type MachineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`

	Items []Machine `json:"items" protobuf:"bytes,2,rep,name=items"`
}
