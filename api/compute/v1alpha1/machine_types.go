// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type Power string

const (
	PowerOn  Power = "On"
	PowerOff Power = "Off"
)

type MachineSpec struct {
	// +optional
	Power Power `json:"power,omitempty" protobuf:"bytes,1,opt,name=power,casttype=Power"`
	// MachineClassRef names the MachineClass, which sets the Machine's resources.
	MachineClassRef LocalObjectReference `json:"machineClassRef"`
	// CellSelector restricts the cells the Machine may be placed on: it selects
	// over ComputeCell labels.
	// +optional
	CellSelector *metav1.LabelSelector `json:"cellSelector,omitempty"`
	// Interfaces are the network interfaces; each is realized by a NetworkAttachment.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []MachineInterface `json:"interfaces,omitempty"`
	// Volumes are the disks; each volumeRef names a Volume in the Machine's namespace, attached through a VolumeAttachment.
	// The first entry is the boot volume: it is booted from, and it may not be removed, replaced or moved, nor its source changed.
	// Later entries may be added or removed; a removed one is hot-unplugged from a running machine, and an added one reaches it with its next power cycle.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []MachineVolume `json:"volumes,omitempty"`
}

// MachineInterface is one network interface of a Machine.
type MachineInterface struct {
	Name       string                  `json:"name"`
	Attachment NetworkAttachmentSource `json:"attachment"`
}

// NetworkAttachmentSource selects the network provider and what it attaches.
// Core copies it verbatim into the NetworkAttachment and never interprets
// Ref or Parameters.
type NetworkAttachmentSource struct {
	// ClassName names the NetworkAttachmentClass, which selects the provider.
	ClassName string `json:"className"`
	// Ref points at a user-owned provider object in the Machine's namespace.
	// +optional
	Ref *TypedObjectReference `json:"ref,omitempty"`
	// Parameters is opaque provider input for ephemeral attachments.
	// +optional
	Parameters *runtime.RawExtension `json:"parameters,omitempty"`
}

// TypedObjectReference references an object of any group in the same namespace.
type TypedObjectReference struct {
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	Kind     string `json:"kind"`
	Name     string `json:"name"`
}

// MachineVolume is one disk of a Machine. Exactly one source is set.
type MachineVolume struct {
	Name string `json:"name"`
	// +optional
	VolumeRef *LocalObjectReference `json:"volumeRef,omitempty"`
	// +optional
	EmptyDisk *EmptyDiskSource `json:"emptyDisk,omitempty"`
}

// LocalObjectReference references an object by name in the same namespace.
type LocalObjectReference struct {
	Name string `json:"name"`
}

// EmptyDiskSource is host-local scratch space that lives as long as the instance.
type EmptyDiskSource struct {
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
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
// Machine's migration. An attempt is in progress while phase is set; its
// fields are cleared when it ends, the others are kept.
type MachineMigrationStatus struct {
	// TargetEpoch is the epoch the attempt moves the Machine to: above
	// status.epoch, and equal to it once the switchover advanced the epoch. Of a
	// delegated Machine it is the epoch that only holds the next place: its next
	// range starts above it.
	// +optional
	TargetEpoch int64 `json:"targetEpoch,omitempty"`
	// +optional
	Phase MigrationPhase `json:"phase,omitempty"`
	// Mode is the mode the attempt runs in, chosen when it started.
	// +optional
	Mode MigrationMode `json:"mode,omitempty"`
	// OfflineReason is why an attempt asked for in Auto runs Offline: the
	// level that refuses Live, the Machine being stopped, or an earlier live
	// attempt from the source epoch that failed. It is empty for an attempt
	// asked for in Offline. Like the attempt's other fields it is cleared when
	// the attempt ends; the Migration condition it ended with names it.
	// +optional
	OfflineReason string `json:"offlineReason,omitempty"`
	// +optional
	Trigger MigrationTrigger `json:"trigger,omitempty"`
	// TargetCell and TargetHost are the attempt's optional hints.
	// +optional
	TargetCell string `json:"targetCell,omitempty"`
	// +optional
	TargetHost string `json:"targetHost,omitempty"`
	// SourceCell and SourceHost are where the source epoch ran when the attempt
	// started.
	// +optional
	SourceCell string `json:"sourceCell,omitempty"`
	// +optional
	SourceHost string `json:"sourceHost,omitempty"`
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// AttemptID names a live attempt: a UUID minted when it starts, never
	// reused, and set once per attempt. The hand-off records it with
	// handedOff, and hands both to the source (its spec.migration); the
	// source's reports are of it.
	// +optional
	AttemptID string `json:"attemptID,omitempty"`
	// HandedOff is the target endpoint a live attempt handed to its source,
	// recorded before the source is handed it, with attemptID. While the
	// attempt rolls back with it set, the source's outcome for it is not
	// known: the transfer may have succeeded, so the target is kept. It is
	// cleared only on positive evidence that the attempt never handed the
	// Machine over: the source reports it durably Cancelled, or durably
	// Failed before its transfer started.
	// +optional
	HandedOff string `json:"handedOff,omitempty"`
	// TargetLost is set once a live attempt saw its target's host or cell
	// Lost. Its rollback then releases the target's grants without waiting
	// for the dead cell, once the source's outcome is known not to be a
	// success: a target that never received the Machine was never promoted.
	// +optional
	TargetLost bool `json:"targetLost,omitempty"`
	// DurableWrites is what the source's host said of its volumes with the
	// success of the transfer (its status.migration.durableWrites), recorded
	// with the phase SwitchingOver. The target gets it with its role: it goes
	// on with the guest's memory only if its volumes have every write that the
	// guest was told is done.
	// +optional
	DurableWrites bool `json:"durableWrites,omitempty"`

	// LastAttemptEpoch is the target epoch of the latest attempt. No later
	// attempt, and no recovery, takes an epoch at or below it.
	// +optional
	LastAttemptEpoch int64 `json:"lastAttemptEpoch,omitempty"`
	// SourceEpoch is the epoch liveAttempts and targetTimedOut count from.
	// +optional
	SourceEpoch int64 `json:"sourceEpoch,omitempty"`
	// LiveAttempts counts the live attempts from sourceEpoch that rolled back
	// with Migrate failing.
	// +optional
	LiveAttempts int32 `json:"liveAttempts,omitempty"`
	// TargetTimedOut is set once a live attempt from sourceEpoch rolled back
	// as no compatible target became Ready in time.
	// +optional
	TargetTimedOut bool `json:"targetTimedOut,omitempty"`
	// Unplaced is set once a live attempt from sourceEpoch was given up because a
	// scheduler found no place for its target. It goes once nothing asks for a
	// migration any more.
	// +optional
	Unplaced *MigrationUnplaced `json:"unplaced,omitempty"`
	// EndTime is when the latest attempt ended.
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`
}

// MigrationUnplaced is what the attempts of a Machine that found no place
// leave for the next one.
type MigrationUnplaced struct {
	// Since is when the first of them started.
	Since metav1.Time `json:"since"`
	// AvoidCells are the cells without a host for the Machine: the next
	// attempt goes to another one if any fits. They start over with a cell that
	// had none again.
	// +optional
	// +listType=atomic
	AvoidCells []string `json:"avoidCells,omitempty"`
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
	Epoch  int64                `json:"epoch"`
	Reason MachineReleaseReason `json:"reason"`
	Since  metav1.Time          `json:"since"`
}

// MachineRecoveryRecord is when a Machine was last recovered.
type MachineRecoveryRecord struct {
	// EndedAt is when the epoch that was recovered ended: its Fence's
	// creation, or its release.
	EndedAt metav1.Time `json:"endedAt"`
	// AdvancedAt is when the Machine moved to the next epoch.
	AdvancedAt metav1.Time `json:"advancedAt"`
}

// MachineReschedule is the value of the reschedule annotation that central saw
// last, and what it asks for: a new place for the Machine, instead of the one it had
// then.
type MachineReschedule struct {
	// Value is the annotation's value. The same one asks for nothing again.
	Value string `json:"value"`
	// Epoch is the epoch that ran then, of a delegated Machine the execution's.
	// The value is used up once another one runs, whatever moved the Machine. It
	// is 0 if none had a place: the next place is a new one anyway.
	Epoch int64 `json:"epoch"`
	// WhileHeld: the Machine showed then that its host is lost and that no
	// recovery starts (Recovery, reason HostsLost), and that has not changed since.
	// Only then is the value the go-ahead to cut that host off, and otherwise it
	// asks for a migration.
	// +optional
	WhileHeld bool `json:"whileHeld,omitempty"`
}

type MachineStatus struct {
	// +optional
	State MachineState `json:"state,omitempty" protobuf:"bytes,1,opt,name=state,casttype=MachineState"`
	// Host is the host the current instance runs on.
	// +optional
	Host string `json:"host,omitempty"`
	// Epoch is the current realization epoch; 0 means not yet expanded.
	// +optional
	Epoch int64 `json:"epoch,omitempty"`
	// DelegatedUpToEpoch is the end of the last range of epochs that was
	// delegated to a cell: epoch+1000 while the current epoch is an
	// assignment. It never goes down, and the next epoch is above it.
	// +optional
	DelegatedUpToEpoch int64 `json:"delegatedUpToEpoch,omitempty"`
	// ExecutionEpoch is the epoch at which the cell of a delegated Machine
	// last reported to run it. It is an observation.
	// +optional
	ExecutionEpoch int64 `json:"executionEpoch,omitempty"`
	// Responsible is who has the Machine: central, or the cell it is delegated to. It
	// is an observation, and shows what the cells reported last.
	// +optional
	Responsible *MachineResponsibility `json:"responsible,omitempty"`
	// Migration is the lifecycle controller's account of the Machine's
	// migration; nil until the Machine was first asked to migrate.
	// +optional
	Migration *MachineMigrationStatus `json:"migration,omitempty"`
	// Release ends the current epoch. It is the point of no return: once it is
	// set, the epoch never runs again, and only the next epoch, or the end of
	// the Machine, removes it. Until then a lost host still ends the epoch by a
	// Fence.
	// +optional
	Release *MachineRelease `json:"release,omitempty"`
	// LastRecovery is the Machine's last recovery, by which the next one backs
	// off. A migration is none. That every cell gave a delegated Machine back, as no host
	// takes it, counts as one.
	// +optional
	LastRecovery *MachineRecoveryRecord `json:"lastRecovery,omitempty"`
	// Reschedule is what the lifecycle controller recorded of the reschedule
	// annotation; nil until the Machine first had one.
	// +optional
	Reschedule *MachineReschedule `json:"reschedule,omitempty"`
	// Conditions holds VolumesReady, written by the instance controller,
	// Recovery, written by the lifecycle controller while it recovers the
	// Machine from a lost host or cell or on the recover annotation, and
	// Migration, written by the lifecycle controller while it migrates it.
	// DelegationReady and LocalEpochsAvailable are written by the instance
	// controller for a Machine whose class asks for local recovery.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// MachineResponsibility says who has a Machine: who may start it, and recovers it.
type MachineResponsibility struct {
	// Name is the cell, or "central"; empty while the Machine changes hands.
	// +optional
	Name string `json:"name,omitempty"`
	// MovingTo is the cell the Machine goes to, until that has it or it stays.
	// +optional
	MovingTo string `json:"movingTo,omitempty"`
	// SinceEpoch is the first epoch that the one responsible may run, and Since when
	// that began.
	// +optional
	SinceEpoch int64 `json:"sinceEpoch,omitempty"`
	// +optional
	Since *metav1.Time `json:"since,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Machine is a user's request for a virtual machine.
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
