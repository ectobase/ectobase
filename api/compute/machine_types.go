// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Power is the desired power state of a Machine.
type Power string

const (
	PowerOn  Power = "On"
	PowerOff Power = "Off"
)

type MachineSpec struct {
	// Power is the desired power state.
	Power Power
	// MachineClassRef names the MachineClass, which sets the Machine's resources.
	MachineClassRef LocalObjectReference
	// CellSelector restricts the cells the Machine may be placed on: it selects
	// over ComputeCell labels.
	CellSelector *metav1.LabelSelector
	// Interfaces are the network interfaces; each is realized by a NetworkAttachment.
	Interfaces []MachineInterface
	// Volumes are the disks; each volumeRef names a Volume in the Machine's namespace, attached through a VolumeAttachment.
	// The first entry is the boot volume: it is booted from, and it may not be removed, replaced or moved, nor its source changed.
	// Later entries may be added or removed; a removed one is hot-unplugged from a running machine, and an added one reaches it with its next power cycle.
	Volumes []MachineVolume
}

// MachineInterface is one network interface of a Machine.
type MachineInterface struct {
	Name       string
	Attachment NetworkAttachmentSource
}

// NetworkAttachmentSource selects the network provider and what it attaches.
// Core copies it verbatim into the NetworkAttachment and never interprets
// Ref or Parameters.
type NetworkAttachmentSource struct {
	// ClassName names the NetworkAttachmentClass, which selects the provider.
	ClassName string
	// Ref points at a user-owned provider object in the Machine's namespace.
	Ref *TypedObjectReference
	// Parameters is opaque provider input for ephemeral attachments.
	Parameters *runtime.RawExtension
}

// TypedObjectReference references an object of any group in the same namespace.
type TypedObjectReference struct {
	APIGroup string
	Kind     string
	Name     string
}

// MachineVolume is one disk of a Machine. Exactly one source is set.
type MachineVolume struct {
	Name      string
	VolumeRef *LocalObjectReference
	EmptyDisk *EmptyDiskSource
}

// LocalObjectReference references an object by name in the same namespace.
type LocalObjectReference struct {
	Name string
}

// EmptyDiskSource is host-local scratch space that lives as long as the instance.
type EmptyDiskSource struct {
	Size *resource.Quantity
}

type MachineState string

const (
	MachineStatePending    MachineState = "Pending"
	MachineStateRunning    MachineState = "Running"
	MachineStateStopped    MachineState = "Stopped"
	MachineStateTerminated MachineState = "Terminated"
	// MachineStatePaused: its guest exists and stands still since a live
	// migration failed. Its host gets it to run again.
	MachineStatePaused MachineState = "Paused"
)

// MigrationMode is how a Machine moves to another host.
type MigrationMode string

const (
	// MigrationModeLive moves the running machine with a live memory transfer.
	MigrationModeLive MigrationMode = "Live"
	// MigrationModeOffline stops the machine, fences its epoch and boots the
	// next one fresh.
	MigrationModeOffline MigrationMode = "Offline"
	// MigrationModeAuto, asked for by annotation only, is Live where possible
	// and Offline otherwise.
	MigrationModeAuto MigrationMode = "Auto"
)

// MigrationPhase is how far a migration attempt got.
type MigrationPhase string

const (
	// MigrationPhasePreparing: a live target is expanded, placed, granted and
	// prepared.
	MigrationPhasePreparing MigrationPhase = "Preparing"
	// MigrationPhaseMigrating: the source has the target's endpoint and
	// transfers the machine.
	MigrationPhaseMigrating MigrationPhase = "Migrating"
	// MigrationPhaseSwitchingOver: the epoch is advanced (or about to be) to
	// the target epoch, which is to run.
	MigrationPhaseSwitchingOver MigrationPhase = "SwitchingOver"
	// MigrationPhaseRollingBack: a live attempt releases its target; the
	// source keeps running.
	MigrationPhaseRollingBack MigrationPhase = "RollingBack"
	// MigrationPhaseStopping: an offline attempt stops the source, then
	// fences it.
	MigrationPhaseStopping MigrationPhase = "Stopping"
)

// MigrationTrigger is what asked for a migration.
type MigrationTrigger string

const (
	// MigrationTriggerManual: the compute.ectobase.dev/migrate annotation.
	MigrationTriggerManual MigrationTrigger = "Manual"
	// MigrationTriggerDrain: the source host drains.
	MigrationTriggerDrain MigrationTrigger = "Drain"
)

// MachineMigrationStatus is the lifecycle controller's account of a
// Machine's migration. An attempt is in progress while Phase is set; its
// fields are cleared when it ends, the others are kept.
type MachineMigrationStatus struct {
	// TargetEpoch is the epoch the attempt moves the Machine to: above
	// status.epoch, and equal to it once the switchover advanced the epoch. Of a
	// delegated Machine it is the epoch that only holds the next place: its next
	// range starts above it.
	TargetEpoch int64
	Phase       MigrationPhase
	// Mode is the mode the attempt runs in, chosen when it started.
	Mode MigrationMode
	// OfflineReason is why an attempt asked for in Auto runs Offline: the
	// level that refuses Live, the Machine being stopped, or an earlier live
	// attempt from the source epoch that failed. It is empty for an attempt
	// asked for in Offline. Like the attempt's other fields it is cleared when
	// the attempt ends; the Migration condition it ended with names it.
	OfflineReason string
	Trigger       MigrationTrigger
	// TargetCell and TargetHost are the attempt's optional hints.
	TargetCell string
	TargetHost string
	// SourceCell and SourceHost are where the source epoch ran when the attempt
	// started.
	SourceCell string
	SourceHost string
	StartTime  *metav1.Time
	Message    string
	// AttemptID names a live attempt: a UUID minted when it starts, never
	// reused, and set once per attempt. The hand-off records it with
	// handedOff, and hands both to the source (its spec.migration); the
	// source's reports are of it.
	AttemptID string
	// HandedOff is the target endpoint a live attempt handed to its source,
	// recorded before the source is handed it, with attemptID. While the
	// attempt rolls back with it set, the source's outcome for it is not
	// known: the transfer may have succeeded, so the target is kept. It is
	// cleared only on positive evidence that the attempt never handed the
	// Machine over: the source reports it durably Cancelled, or durably
	// Failed before its transfer started.
	HandedOff string
	// TargetLost is set once a live attempt saw its target's host or cell
	// Lost. Its rollback then releases the target's grants without waiting
	// for the dead cell, once the source's outcome is known not to be a
	// success: a target that never received the Machine was never promoted.
	TargetLost bool
	// DurableWrites is what the source's host said of its volumes with the
	// success of the transfer (its status.migration.durableWrites), recorded
	// with the phase SwitchingOver. The target gets it with its role: it goes
	// on with the guest's memory only if its volumes have every write that the
	// guest was told is done.
	DurableWrites bool

	// LastAttemptEpoch is the target epoch of the latest attempt. No later
	// attempt, and no recovery, takes an epoch at or below it.
	LastAttemptEpoch int64
	// SourceEpoch is the epoch LiveAttempts and TargetTimedOut count from.
	SourceEpoch int64
	// LiveAttempts counts the live attempts from SourceEpoch that rolled back
	// with Migrate failing.
	LiveAttempts int32
	// TargetTimedOut is set once a live attempt from SourceEpoch rolled back
	// as no compatible target became Ready in time.
	TargetTimedOut bool
	// Unplaced is set once a live attempt from SourceEpoch was given up because a
	// scheduler found no place for its target. It goes once nothing asks for a
	// migration any more.
	Unplaced *MigrationUnplaced
	// EndTime is when the latest attempt ended.
	EndTime *metav1.Time
}

// MigrationUnplaced is what the attempts of a Machine that found no place
// leave for the next one.
type MigrationUnplaced struct {
	// Since is when the first of them started.
	Since metav1.Time
	// AvoidCells are the cells without a host for the Machine: the next
	// attempt goes to another one if any fits. They start over with a cell that
	// had none again.
	AvoidCells []string
}

// MachineReleaseReason is why a Machine lets go of its current epoch without a
// fence.
type MachineReleaseReason string

const (
	// ReleaseReasonMigration: an offline migration moves the Machine.
	ReleaseReasonMigration MachineReleaseReason = "Migration"
	// ReleaseReasonTerminated: its machine ended and starts again.
	ReleaseReasonTerminated MachineReleaseReason = "Terminated"
	// ReleaseReasonBindingChanged: its machine belongs to an earlier binding of
	// an interface.
	ReleaseReasonBindingChanged MachineReleaseReason = "BindingChanged"
	// ReleaseReasonMemoryDropped: a live migration's target did not get every
	// write its guest was told is done, and starts from its volumes.
	ReleaseReasonMemoryDropped MachineReleaseReason = "MemoryDropped"
	// ReleaseReasonHostLost: its host is lost. Its Fence follows, unless the host is back
	// and lets go first.
	ReleaseReasonHostLost MachineReleaseReason = "HostLost"
	// ReleaseReasonDeleted: the Machine is deleted.
	ReleaseReasonDeleted MachineReleaseReason = "Deleted"
)

// MachineRelease is the end of a Machine's current epoch by its own hosts: its
// instance and grants are deleted. The next epoch begins once no grant of the
// Machine is left and each of its instances is gone or being deleted: such an
// instance is granted nothing any more.
type MachineRelease struct {
	// Epoch is the epoch that ends: status.epoch.
	Epoch  int64
	Reason MachineReleaseReason
	Since  metav1.Time
}

// MachineRecoveryRecord is when a Machine was last recovered.
type MachineRecoveryRecord struct {
	// EndedAt is when the epoch that was recovered ended: its Fence's
	// creation, or its release.
	EndedAt metav1.Time
	// AdvancedAt is when the Machine moved to the next epoch.
	AdvancedAt metav1.Time
}

// MachineReschedule is the value of the reschedule annotation that central saw
// last, and what it asks for: a new place for the Machine, instead of the one it had
// then.
type MachineReschedule struct {
	// Value is the annotation's value. The same one asks for nothing again.
	Value string
	// Epoch is the epoch that ran then, of a delegated Machine the execution's.
	// The value is used up once another one runs, whatever moved the Machine. It
	// is 0 if none had a place: the next place is a new one anyway.
	Epoch int64
	// WhileHeld: the Machine showed then that its host is lost and that no
	// recovery starts (Recovery, reason HostsLost), and that has not changed since.
	// Only then is the value the go-ahead to cut that host off, and otherwise it
	// asks for a migration.
	WhileHeld bool
}

type MachineStatus struct {
	// State is the observed lifecycle state.
	State MachineState
	// Host is the host the current instance runs on.
	Host string
	// Epoch is the current realization epoch; 0 means not yet expanded.
	Epoch int64
	// DelegatedUpToEpoch is the end of the last range of epochs that was
	// delegated to a cell: epoch+1000 while the current epoch is an
	// assignment. It never goes down, and the next epoch is above it.
	DelegatedUpToEpoch int64
	// ExecutionEpoch is the epoch at which the cell of a delegated Machine
	// last reported to run it. It is an observation.
	ExecutionEpoch int64
	// Responsible is who has the Machine: central, or the cell it is delegated to. It
	// is an observation, and shows what the cells reported last.
	Responsible *MachineResponsibility
	// Migration is the lifecycle controller's account of the Machine's
	// migration; nil until the Machine was first asked to migrate.
	Migration *MachineMigrationStatus
	// Release ends the current epoch. It is the point of no return: once it is
	// set, the epoch never runs again, and only the next epoch, or the end of
	// the Machine, removes it. Until then a lost host still ends the epoch by a
	// Fence.
	Release *MachineRelease
	// LastRecovery is the Machine's last recovery, by which the next one backs
	// off. A migration is none. That every cell gave a delegated Machine back, as no host
	// takes it, counts as one.
	LastRecovery *MachineRecoveryRecord
	// Reschedule is what the lifecycle controller recorded of the reschedule
	// annotation; nil until the Machine first had one.
	Reschedule *MachineReschedule
	// Conditions holds VolumesReady, written by the instance controller,
	// Recovery, written by the lifecycle controller while it recovers the
	// Machine from a lost host or cell or on the recover annotation, and
	// Migration, written by the lifecycle controller while it migrates it.
	// DelegationReady and LocalEpochsAvailable are written by the instance
	// controller for a Machine whose class asks for local recovery.
	Conditions []metav1.Condition
}

// MachineResponsibility says who has a Machine: who may start it, and recovers it.
type MachineResponsibility struct {
	// Name is the cell, or "central"; empty while the Machine changes hands.
	Name string
	// MovingTo is the cell the Machine goes to, until that has it or it stays.
	MovingTo string
	// SinceEpoch is the first epoch that the one responsible may run, and Since when
	// that began.
	SinceEpoch int64
	Since      *metav1.Time
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Machine is a user's request for a virtual machine.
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
