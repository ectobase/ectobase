// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Power is whether a VM is to run.
type Power string

const (
	PowerOn  Power = "On"
	PowerOff Power = "Off"
)

// EvictionStrategy says who moves a Machine off a host or a cell that is drained.
type EvictionStrategy string

// EvictionStrategyExternal: a controller outside of ectobase does. The Machine's condition
// EvictionRequested tells it when.
const EvictionStrategyExternal EvictionStrategy = "External"

type MachineSpec struct {
	// Power is whether the VM is to run. Empty means On.
	Power Power
	// MachineClassRef names the MachineClass, which sets the cpu and memory of the VM.
	MachineClassRef LocalObjectReference
	// CellSelector restricts the cells that the Machine may be given to, by the labels of
	// the ComputeCells. Empty allows every cell.
	CellSelector *metav1.LabelSelector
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
	Interfaces []MachineInterface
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
	Volumes []MachineVolume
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
	EvictionStrategy EvictionStrategy
}

// MachineInterface is one network interface of a Machine.
type MachineInterface struct {
	Name       string
	Attachment NetworkAttachmentSource
}

// NetworkAttachmentSource says which network an interface joins. Ref is for the network
// provider alone: ectobase hands it on and does not read the object.
type NetworkAttachmentSource struct {
	// ClassName names the NetworkAttachmentClass, which selects the network provider.
	ClassName string
	// Ref names an object of the network provider in the Machine's namespace, a network
	// for example. What can be set for an interface is in the provider's objects.
	//
	// A VM that runs keeps the network that it has. Another one comes with its next offline
	// move, and the Machine says NetworkChangePending until then.
	Ref *TypedObjectReference
}

// TypedObjectReference names an object of any API group in the same namespace.
type TypedObjectReference struct {
	APIGroup string
	Kind     string
	Name     string
}

// MachineVolume is one disk of a Machine. A local disk that is lost with each run of the
// VM is one too, of a VolumeClass for that.
type MachineVolume struct {
	Name      string
	VolumeRef LocalObjectReference
	// VolumeUID is the UID of the Volume that is meant. A Volume of that name with another UID
	// is not attached. Empty takes whichever has the name.
	VolumeUID types.UID
}

// LocalObjectReference names an object in the same namespace.
type LocalObjectReference struct {
	Name string
}

type MachineState string

const (
	MachineStatePending    MachineState = "Pending"
	MachineStateRunning    MachineState = "Running"
	MachineStateStopped    MachineState = "Stopped"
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
	TargetEpoch int64
	Phase       MigrationPhase
	// Mode is the mode the attempt runs in, chosen when it started.
	Mode MigrationMode
	// OfflineReason is why an attempt that was asked for in Auto runs Offline: what
	// refuses Live, that the VM is off, or an earlier live attempt that failed.
	OfflineReason string
	Trigger       MigrationTrigger
	// SourceCell is the cell that the Machine leaves.
	SourceCell string
	SourceHost string
	StartTime  *metav1.Time
	Message    string
	// AttemptID names a live attempt: a UUID that is never used again. What the hosts
	// report of the migration names it too.
	AttemptID string
	// HandedOff is the address of the target that a live attempt gave to its source. It is
	// recorded before the source gets it.
	//
	// From then on the guest may have moved, whatever else is known. So an attempt that is
	// given up with it set keeps the target until the source says for certain that the
	// guest stayed.
	HandedOff string

	// LastAttemptEpoch is the highest epoch that the latest attempt took. For a live one
	// it is the end of the range that was prepared for the target. No later attempt and no
	// recovery takes an epoch at or below it.
	LastAttemptEpoch int64
	// SourceEpoch is the epoch that liveAttempts, targetTimedOut and unplaced are about.
	SourceEpoch int64
	// LiveAttempts counts the live attempts from sourceEpoch whose transfer failed.
	LiveAttempts int32
	// TargetTimedOut is set once a live attempt from sourceEpoch was given up because no
	// host got ready to receive the guest in time.
	TargetTimedOut bool
	// Unplaced is set once an attempt from sourceEpoch was given up because there was no
	// place for the Machine. It goes once nothing asks for a migration any more.
	Unplaced *MigrationUnplaced
	// EndTime is when the latest attempt ended.
	EndTime *metav1.Time
}

// MigrationUnplaced is what is kept of attempts that found no place.
type MigrationUnplaced struct {
	// Since is when the first of these attempts started.
	Since metav1.Time
	// AvoidCells are the cells that had no host for the Machine. The next attempt goes to
	// another cell if one fits. The list begins anew once a cell in it is tried again
	// without success.
	AvoidCells []string
}

// MachineRecoveryRecord is when a Machine was last recovered.
type MachineRecoveryRecord struct {
	// EndedAt is when the epoch that was recovered ended: when its Fence was made, or when
	// it was released.
	EndedAt metav1.Time
	// AdvancedAt is when the Machine moved to the next epoch.
	AdvancedAt metav1.Time
}

// MachineReschedule is the value of the annotation compute.ectobase.dev/reschedule that
// central saw last, and what it asks for.
type MachineReschedule struct {
	// Value is the annotation's value. The same value asks for nothing again.
	Value string
	// Epoch is the epoch that ran in the cell when central saw the value. Once another one
	// runs the value is used up, whatever moved the Machine. 0: nothing ran then, so the
	// next place is a new one anyway.
	Epoch int64
	// WhileHeld is set if the Machine's host was lost and its cell held every recovery
	// back (HostsLost) when central saw the value, and that is still so. Only then is the
	// value the order to cut that host off. Otherwise it asks for a migration.
	WhileHeld bool
}

type MachineStatus struct {
	// State is what the VM does, as its host reported it last.
	State MachineState
	// Host is the name of the host that the VM runs on, in the Machine's cell.
	Host string
	// Epoch is the epoch of the Machine's current assignment. 0: there is none yet. The
	// runs in the cell have the epochs above it, up to delegatedUpToEpoch.
	Epoch int64
	// DelegatedUpToEpoch is the last epoch of the range that the cell got with the
	// assignment: epoch+1000. It never goes down, and the next assignment begins above it.
	DelegatedUpToEpoch int64
	// InterfacesUpToEpoch is the end of the last range of epochs that an interface got which
	// was added after the assignment was made. The others have the Machine's epochs. It never
	// goes down, and the next assignment, and the next such interface, begins above it.
	InterfacesUpToEpoch int64
	// ExecutionEpoch is the epoch at which the VM runs, as its cell reported it last.
	// Nothing is decided by it.
	ExecutionEpoch int64
	// Responsible is who has the Machine: central, or its cell. It shows what the cells
	// reported last, and nothing is decided by it.
	Responsible *MachineResponsibility
	// Migration is the state of the Machine's migration, as far as central leads it. It is
	// absent until the Machine is first asked to migrate.
	Migration *MachineMigrationStatus
	// LastRecovery is when central last recovered the Machine. The next recovery waits
	// longer if it follows soon. It also counts if the cell gave the Machine back because
	// it had no host for it. A migration does not count.
	LastRecovery *MachineRecoveryRecord
	// Reschedule is the last value of the annotation compute.ectobase.dev/reschedule that
	// central took note of.
	Reschedule *MachineReschedule
	// Volumes are the disks of the VM, as its host reported them last: each of
	// spec.volumes, and those that were removed there and that its host still has.
	Volumes []MachineVolumeStatus
	// GuestActivationPending is the host's last hint about a guest driver.
	// An absent report says nothing about the guest.
	GuestActivationPending *MachineGuestActivation
	// Conditions say what the Machine waits for, and what central does with it.
	// VolumesReady, DelegationReady and LocalEpochsAvailable are there as a rule.
	// NetworkReady, HostScheduled, InstanceReady, VolumesAuthorized and EvictionRequested
	// are there only while something needs attention, and Migration and Recovery once
	// there was one.
	Conditions []metav1.Condition
}

// MachineGuestActivation names devices plugged into a running VM for which
// its host has seen no guest driver activation. The guest might already use
// them. This is advice only. It never changes whether the VM has the disk.
type MachineGuestActivation struct {
	// ObservedGeneration is the generation of the Machine.
	ObservedGeneration int64
	// ExecutionEpoch is the execution the guest ran in.
	ExecutionEpoch int64
	// ObservedAt is when the host made the observation. It is stale after
	// five minutes, or when the generation or the execution changes.
	ObservedAt metav1.Time
	// Volumes are the names of disks in spec.volumes.
	Volumes []string
	// Interfaces are the names of cards in spec.interfaces.
	Interfaces []string
}

// MachineVolumeStatus is one disk of a Machine, and whether the VM has it.
//
// It is about the present attachment: a disk that was removed and comes back starts anew with
// attached false.
type MachineVolumeStatus struct {
	// Name of the disk in the Machine.
	Name string
	// VolumeUID is the UID of its Volume. It is empty until the Machine has the Volume.
	VolumeUID types.UID
	// Serial is the serial number that the guest sees: the first 20 characters of
	// volumeUID. On Linux the disk is /dev/disk/by-id/virtio-<serial>.
	Serial string
	// Attached is whether the VM has the disk, on or off. Whether its guest uses it, only
	// the guest knows.
	Attached bool
	// Message says what the disk waits for: to come to the VM, or to leave it.
	Message string
}

// MachineResponsibility says who has a Machine: who may start it, and recovers it.
type MachineResponsibility struct {
	// Name is the cell, or "central"; empty while the Machine changes hands.
	Name string
	// MovingTo is the cell that the Machine goes to, while it changes hands.
	MovingTo string
	// SinceEpoch is the first epoch that the one responsible may run.
	SinceEpoch int64
	Since      *metav1.Time
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Machine is a virtual machine that a user asks for.
type Machine struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   MachineSpec
	Status MachineStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineList is a list of Machine objects.
type MachineList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []Machine
}
