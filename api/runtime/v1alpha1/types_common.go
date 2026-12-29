// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Role is what a MachineInstance is for.
type Role string

const (
	// RoleMigrationTarget: an instance in a cell that is to receive a live migration. It
	// becomes the execution of its epoch once it has.
	RoleMigrationTarget Role = "MigrationTarget"
	// RoleAssignment: the instance by which central gives a Machine to a cell. It runs on
	// no host. The cell runs the Machine as executions, at the epochs that spec.delegation
	// gives it.
	RoleAssignment Role = "Assignment"
	// RoleExecution: one run of the VM on a host, at one epoch. The cell creates it, and
	// central does not have it.
	RoleExecution Role = "Execution"
	// RoleReservation: an instance that holds a place in another cell for a Machine that
	// is to move there. It never runs and gets no grants. The first execution of the next
	// assignment takes its place.
	RoleReservation Role = "Reservation"
)

// GrantMode is what the holder of a grant may do with the volume or interface.
type GrantMode string

const (
	// GrantModeActive: the holder uses the volume or interface.
	GrantModeActive GrantMode = "Active"
	// GrantModeMigrationTarget: the holder waits for a live migration. It may prepare the
	// volume or interface, and use it only once it has taken over.
	GrantModeMigrationTarget GrantMode = "MigrationTarget"
)

// MachineReference names a Machine in the same namespace.
type MachineReference struct {
	// Name of the Machine.
	Name string `json:"name"`
	// UID of the Machine. A Machine that is created again under the same name is another
	// one.
	UID types.UID `json:"uid"`
}

// HostReference names a Host by name and UID, and its generation. A Host that is created
// again under the same name is another Host.
type HostReference struct {
	// Name of the Host.
	Name string `json:"name"`
	// UID of the Host.
	UID types.UID `json:"uid"`
	// Generation is the host's generation (status.hostGeneration.name of the Host) at the
	// time of the binding. What was bound under a generation ends with it, even if the
	// host goes on under another one.
	Generation string `json:"generation"`
}

// SameHost reports whether both name one Host incarnation, of whatever
// generations.
func (r HostReference) SameHost(o HostReference) bool { return r.Name == o.Name && r.UID == o.UID }

// StorageProviderReference names the VolumePool that serves a volume. A pool that is
// created again under the same name is another one.
type StorageProviderReference struct {
	// Name of the VolumePool.
	Name string `json:"name"`
	// UID of the VolumePool.
	UID types.UID `json:"uid"`
}

// NetworkPluginReference names the NetworkPlugin that serves an interface. A plugin that
// is registered again under the same name is another one. A restart of the provider
// changes neither name nor UID.
type NetworkPluginReference struct {
	// Name of the NetworkPlugin.
	Name string `json:"name"`
	// UID of the NetworkPlugin.
	UID types.UID `json:"uid"`
}

// HostBinding says which host a grant of an execution is bound to. The cell controller
// manager writes it in the cell, and the provider reads there which host it is to serve.
// It is not in central.
type HostBinding struct {
	// Revision counts the bindings of the grant, from 1. Whatever else changes in a
	// binding gets a higher revision, and none is used twice. It has nothing to do with an
	// epoch.
	Revision int64 `json:"revision"`
	// HostRef is the host.
	HostRef HostReference `json:"hostRef"`
	// InstanceUID is the UID of the instance that holds the grant.
	InstanceUID types.UID `json:"instanceUID"`
	// MachineEpoch is the spec.epoch of that instance. The spec.epoch of a
	// VolumeAttachment counts for its Volume, so the two are never compared.
	MachineEpoch int64 `json:"machineEpoch"`
}

// VolumeAuthorization is a storage provider's permission for one host binding of a grant
// to use the volume.
type VolumeAuthorization struct {
	// BindingRevision is the revision of the status.hostBinding that it was given for.
	BindingRevision int64 `json:"bindingRevision"`
	// HostRef is the host of that binding. The host uses the volume only if the revision
	// and the host are its own.
	HostRef HostReference `json:"hostRef"`
	// Credential is what the host logs in to the storage backend with. It is empty if the
	// backend needs none. It is secret, and only for this host.
	// +optional
	Credential []byte `json:"credential,omitempty"`
}

// EpochDelegation is the range of epochs that a cell may use: from spec.epoch+1 of the
// object that has it, to upToEpoch. Nobody ever uses spec.epoch itself.
type EpochDelegation struct {
	// UpToEpoch is the last epoch of the range: spec.epoch+1000.
	UpToEpoch int64 `json:"upToEpoch"`
	// From names the assignment in another cell from which a live migration to this one
	// comes. The range is then only prepared: it gives no right to write until this cell
	// runs the guest that arrived. That ends the other cell's range at the backend.
	// +optional
	From *DelegationSource `json:"from,omitempty"`
	// Withdrawn: central takes the prepared range back, before anybody took over with it.
	// The backend refuses that if this cell has the Machine by then. Only grants have it,
	// and it is the only field here that changes.
	// +optional
	Withdrawn bool `json:"withdrawn,omitempty"`
}

// DelegationSource is what a prepared range takes over from.
type DelegationSource struct {
	// AssignmentUID is the UID of the assignment in the other cell.
	AssignmentUID types.UID `json:"assignmentUID"`
	// GrantUID is, on a grant, the UID of that assignment's grant for the same volume or
	// interface.
	// +optional
	GrantUID types.UID `json:"grantUID,omitempty"`
}

// AssignmentReference names the assignment that an object of a cell belongs to, in the
// same namespace.
type AssignmentReference struct {
	// Name of the assignment.
	Name string `json:"name"`
	// UID of the assignment in central, not of its copy in the cell. The backends know the
	// delegation by it.
	UID types.UID `json:"uid"`
}

// GrantAssignmentReference names the assignment that a grant of an execution belongs to,
// and the assignment's grant that it comes from.
type GrantAssignmentReference struct {
	// Name of the assignment.
	Name string `json:"name"`
	// UID of the assignment in central, not of its copy in the cell.
	UID types.UID `json:"uid"`
	// GrantUID is the UID of the assignment's grant for the same volume or interface in
	// central.
	GrantUID types.UID `json:"grantUID"`
	// FromGrantUID is, on a grant that receives a live migration from another cell, the
	// UID of the grant there that it takes over from.
	// +optional
	FromGrantUID types.UID `json:"fromGrantUID,omitempty"`
}

// DelegationPhase is how far a delegation is. It only moves forward.
type DelegationPhase string

const (
	// DelegationPhasePreparing: not every backend has the delegation on record yet, and
	// nothing may run. An assignment without a phase is Preparing.
	DelegationPhasePreparing DelegationPhase = "Preparing"
	// DelegationPhaseActive: every backend has it on record. The cell runs the Machine and
	// decides about it.
	DelegationPhaseActive DelegationPhase = "Active"
	// DelegationPhaseRevoking: central ends it. The cell starts nothing more, but a
	// backend may still accept its epochs.
	DelegationPhaseRevoking DelegationPhase = "Revoking"
	// DelegationPhaseRevoked: every backend has ended it for good.
	DelegationPhaseRevoked DelegationPhase = "Revoked"
)

// DelegatedSubjects is the record of the volumes and interfaces that an assignment
// (status.delegation) or an execution (status.execution) has grants for. A Fence is made
// from it.
//
// A volume or interface is recorded before its grant is created, and taken off only once
// the backend has released that grant or its epoch is fenced. So everything that a backend
// may still accept is on record, whichever grants exist. A grant that is not on record is
// deleted. Nothing is added any more once a Fence is to be made.
type DelegatedSubjects struct {
	// Volumes, each once. upToEpoch is the end of the volume's range for a delegation, and
	// the epoch of its grant for an execution.
	// +optional
	// +listType=atomic
	Volumes []FenceVolume `json:"volumes,omitempty"`
	// Plugins are the interfaces, each once, sorted by their network plugin. upToEpoch is as
	// for a volume.
	// +optional
	// +listType=atomic
	Plugins []FenceNetworkPlugin `json:"plugins,omitempty"`
}

// InstanceDelegationStatus is the state of an assignment's delegation at all of its
// backends.
type InstanceDelegationStatus struct {
	// Phase is how far the delegation is. Central writes it, and the cell agent copies it to
	// the cell. The other fields are in central only.
	Phase DelegationPhase `json:"phase"`
	// RevokeReason is the reason of the Fence that ends the delegation: CellLost or
	// Manual. It is set in the phase Revoking and never changes.
	//
	// If it is empty in that phase, no Fence is needed so far: the delegation ends with
	// the release of its grants. If that is not enough, central makes a Fence and sets the
	// reason then.
	// +optional
	RevokeReason FenceReason `json:"revokeReason,omitempty"`
	// Subjects are the volumes and interfaces of the delegation. From Revoking on nothing
	// is added. If the delegation ended without a Fence, all of them were released and the
	// record is empty.
	// +optional
	Subjects *DelegatedSubjects `json:"subjects,omitempty"`
}

// InstanceExecution is a cell's record of the current run of a Machine. The cell
// controller manager writes it on the cell's copy of the assignment and decides by it.
//
// Central only gets a report of some of it, to show: epoch, hostRef, handover,
// missingWrites, and release if the cell gives the Machine back.
type InstanceExecution struct {
	// Epoch is the epoch of the current execution. It only rises. The cell raises it once
	// the epoch before is over: either its host has let go of everything, or a Fence has
	// cut it off. At the end of a live migration it becomes lastEpoch.
	Epoch int64 `json:"epoch"`
	// HostRef is the host that the execution was last seen on. Once release or fenceReason
	// is set it no longer changes, but for this: if no host was known at the release, one
	// that turns up afterwards is still recorded.
	// +optional
	HostRef *HostReference `json:"hostRef,omitempty"`
	// Release, once set, ends the epoch for good. Its execution and grants are deleted,
	// its host lets go of them, and the next epoch begins once nothing is left.
	//
	// After the reason NoRoom no further epoch begins. The cell agent reports it to central,
	// which ends the range and places the Machine anew.
	// +optional
	Release *ExecutionRelease `json:"release,omitempty"`
	// Previous is how the epoch before this one ended. It is not set for the first one.
	// +optional
	Previous *ExecutionEnd `json:"previous,omitempty"`
	// FenceReason, once set, says that the epoch is cut off by a Fence, and why. It goes
	// only with the next epoch.
	//
	//   - HostLost: the host is lost and will not let go.
	//   - ReleaseUnsure: the host is alive. It let go without knowing whether every write
	//     arrived, or did not let go in time.
	// +optional
	FenceReason FenceReason `json:"fenceReason,omitempty"`
	// Subjects are the volumes and interfaces that the execution has grants for.
	// +optional
	Subjects *DelegatedSubjects `json:"subjects,omitempty"`
	// LastEpoch is the last epoch that the cell used, if that is above epoch: a live
	// migration goes there, or did not get there. The next epoch is above it, since a
	// backend may already know it.
	// +optional
	LastEpoch int64 `json:"lastEpoch,omitempty"`
	// Migration is the live migration within the cell that is under way, to lastEpoch.
	// +optional
	Migration *ExecutionMigrationStatus `json:"migration,omitempty"`
	// Handover is this cell's part in a live migration from or to another cell.
	// +optional
	Handover *ExecutionHandover `json:"handover,omitempty"`
	// MissingWrites names the volumes that may lack their last writes, each with the
	// latest epoch that ended so. An entry stays as long as the assignment, so that
	// central still learns of it after it was away.
	// +optional
	// +listType=map
	// +listMapKey=volumeUID
	MissingWrites []MissingWrites `json:"missingWrites,omitempty"`
}

// MissingWrites is a volume that may lack writes that its guest was told are done: the
// host did not confirm that all of them arrived, and was cut off.
type MissingWrites struct {
	// VolumeUID is the UID of the Volume.
	VolumeUID types.UID `json:"volumeUID"`
	// Epoch is the epoch of the Volume that ended so.
	Epoch int64 `json:"epoch"`
	// Host is that host. It is empty if the guest came from another cell, so that this one
	// does not know it.
	// +optional
	Host string `json:"host,omitempty"`
}

// Responsibility says who has a Machine: who may start it, and who recovers it.
type Responsibility struct {
	// Name of the cell, or "central". It is empty while the Machine changes hands.
	// +optional
	Name string `json:"name,omitempty"`
	// MovingTo is the cell that the Machine is moving to. It goes once that cell has the
	// Machine, or the Machine stays.
	// +optional
	MovingTo string `json:"movingTo,omitempty"`
	// SinceEpoch is the first epoch that the one responsible may run.
	// +optional
	SinceEpoch int64 `json:"sinceEpoch,omitempty"`
	// Since is when that began.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`
}

// HandoverState is how far a cell is with its part of a live migration between two cells.
//
// The cell that the guest comes from gives the Machine up before it sends the guest. From
// Sending on it starts the Machine nowhere else, until its host says for good that the
// guest stayed.
type HandoverState string

// The source's cell gives the Machine up before it sends the guest: from Sending on it
// starts no other run of it, until the source's host says for good that the guest
// stayed. The target's cell has the Machine once the backend of its first disk promoted
// it there.
const (
	// HandoverSending: the host may have been told to send the guest.
	HandoverSending HandoverState = "Sending"
	// HandoverStayed: the guest was not sent and never will be. The Machine stays in this
	// cell.
	HandoverStayed HandoverState = "Stayed"
	// HandoverLeft: the host says that the guest has left. This cell never runs the
	// Machine again.
	HandoverLeft HandoverState = "Left"
	// HandoverLost: the epoch ended without a word on the guest, for example because the
	// host was lost. This cell does not know where the guest is, and never runs the
	// Machine again.
	HandoverLost HandoverState = "Lost"
	// HandoverReceiving: this cell is ready to receive the guest, or is getting ready.
	HandoverReceiving HandoverState = "Receiving"
	// HandoverNoGuest: no guest arrived that this cell could go on with. It still takes
	// over if an order for that was already on its way.
	HandoverNoGuest HandoverState = "NoGuest"
	// HandoverTookOver: this cell has the Machine.
	HandoverTookOver HandoverState = "TookOver"
)

// ExecutionHandover is a cell's part in a live migration between two cells.
type ExecutionHandover struct {
	// AttemptID is the attempt (status.migration.attemptID of the Machine).
	AttemptID string `json:"attemptID"`
	// State is how far this cell is.
	State HandoverState `json:"state"`
	// Endpoint is where the receiving host waits for the guest.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// Message says why the state is Stayed, Lost or NoGuest.
	// +optional
	Message string `json:"message,omitempty"`
}

// Used is the last epoch that the cell used: the next one is above it.
func (e *InstanceExecution) Used() int64 { return max(e.Epoch, e.LastEpoch) }

// GivenBack: the cell had no room for the Machine, and does not start it any more.
func (e *InstanceExecution) GivenBack() bool {
	return e.Release != nil && e.Release.Reason == ExecutionNoRoom
}

// ExecutionMigrationStatus is a live migration inside a cell. The source is the execution
// at status.execution.epoch. It runs the VM until its host says for good that the guest
// has left. The target is the instance at lastEpoch.
type ExecutionMigrationStatus struct {
	// AttemptID names the attempt.
	AttemptID string `json:"attemptID"`
	// StartedAt is when the attempt began.
	StartedAt metav1.Time `json:"startedAt"`
	// HandedOff is the endpoint of the target. It is set before the source is told to go
	// there. From then on only the word of the source's host ends the attempt.
	// +optional
	HandedOff string `json:"handedOff,omitempty"`
	// RollingBack is why the attempt is given up. If the guest has left all the same, the
	// Machine goes on at the target.
	// +optional
	RollingBack string `json:"rollingBack,omitempty"`
}

// ExecutionEndReason is why an epoch ended.
type ExecutionEndReason string

const (
	// ExecutionHostLost: the host was lost, and a Fence cut it off.
	ExecutionHostLost ExecutionEndReason = "HostLost"
	// ExecutionMigration: the VM left its host, which is drained.
	ExecutionMigration ExecutionEndReason = "Migration"
	// ExecutionTerminated: the VM ended, on a host that is alive.
	ExecutionTerminated ExecutionEndReason = "Terminated"
	// ExecutionMemoryDropped: a live migration arrived without all of the guest's memory
	// or writes. The Machine starts anew from its volumes.
	ExecutionMemoryDropped ExecutionEndReason = "MemoryDropped"
	// ExecutionBindingChanged: a grant can never be used at this epoch, because the
	// backend has another binding or a later epoch on record.
	ExecutionBindingChanged ExecutionEndReason = "BindingChanged"
	// ExecutionNoRoom: no healthy host of the cell has room for the Machine. The cell
	// gives it back to central, which places it anew.
	ExecutionNoRoom ExecutionEndReason = "NoRoom"
)

// ExecutionRelease is the end of an epoch whose host lets go by itself, without a Fence.
type ExecutionRelease struct {
	// Reason is Migration, Terminated, MemoryDropped, BindingChanged or NoRoom.
	Reason ExecutionEndReason `json:"reason"`
	// Since is when the epoch ended.
	Since metav1.Time `json:"since"`
}

// ExecutionEnd is how an epoch ended.
type ExecutionEnd struct {
	// Reason why it ended.
	Reason ExecutionEndReason `json:"reason"`
	// EndedAt is when its host was told to let go, or its Fence was made.
	EndedAt metav1.Time `json:"endedAt"`
	// AdvancedAt is when the next epoch began.
	AdvancedAt metav1.Time `json:"advancedAt"`
	// DurableWrites is, after a live migration, the word of the host that the guest left:
	// every write that the guest was told is done is in the volumes.
	// +optional
	DurableWrites bool `json:"durableWrites,omitempty"`
	// HostRef is the host it had, if any. After MemoryDropped it is the host that the
	// guest arrived at, and the next execution prefers that one.
	// +optional
	HostRef *HostReference `json:"hostRef,omitempty"`
}

// LocalObjectReference names an object in the same namespace.
type LocalObjectReference struct {
	// Name of the object.
	Name string `json:"name"`
}

// TypedObjectReference names an object of any kind in the same namespace.
type TypedObjectReference struct {
	// APIGroup of the object. Empty is the core group.
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	// Kind of the object.
	Kind string `json:"kind"`
	// Name of the object.
	Name string `json:"name"`
}

// MigrationMode is a way in which a Machine may move to another host.
type MigrationMode string

const (
	// MigrationModeLive: the VM keeps running while it moves.
	MigrationModeLive MigrationMode = "Live"
	// MigrationModeOffline: the VM is stopped, and started on the other host.
	MigrationModeOffline MigrationMode = "Offline"
)

// InstanceClassMigration is how the MachineClass allows its Machines to move.
type InstanceClassMigration struct {
	// Modes that are allowed. An empty list means none.
	// +optional
	// +listType=set
	Modes []MigrationMode `json:"modes,omitempty"`
}

// InstanceMigrationPhase is how far a live migration is, as the host that the guest leaves
// reports it.
type InstanceMigrationPhase string

const (
	// InstanceMigrationRunning: the transfer is under way.
	InstanceMigrationRunning InstanceMigrationPhase = "Running"
	// InstanceMigrationSucceeded: the guest has left.
	InstanceMigrationSucceeded InstanceMigrationPhase = "Succeeded"
	// InstanceMigrationFailed: the attempt is over. Unless transferStarted is set, the
	// guest is still on this host.
	InstanceMigrationFailed InstanceMigrationPhase = "Failed"
	// InstanceMigrationCancelled: the attempt was called off, and the guest is still on
	// this host.
	InstanceMigrationCancelled InstanceMigrationPhase = "Cancelled"
	// InstanceMigrationCancelRequested: the transfer was told to stop and has not stopped
	// yet. It can still end in any other phase.
	InstanceMigrationCancelRequested InstanceMigrationPhase = "CancelRequested"
)

// InstanceClass is what the MachineClass said when the instance was created.
type InstanceClass struct {
	// Name of the MachineClass.
	Name string `json:"name"`
	// Resources are the cpu and memory of the VM.
	Resources corev1.ResourceList `json:"resources"`
	// Migration is how the VM may move. If it is not set, both Live and Offline are
	// allowed.
	// +optional
	Migration *InstanceClassMigration `json:"migration,omitempty"`
}

// GrantPhase is how far a provider is with a grant.
type GrantPhase string

const (
	// GrantPhasePending: the provider has not yet said where it can serve the grant.
	GrantPhasePending GrantPhase = "Pending"
	// GrantPhaseConstrained: the provider has said in which cells it can serve the grant
	// (allowedTopology), and waits for the placement.
	GrantPhaseConstrained GrantPhase = "Constrained"
	// GrantPhaseReady: the backend has the grant, and the host has what it needs to use it
	// (context).
	GrantPhaseReady GrantPhase = "Ready"
)

// HandoverEnd is how the host that a guest left ended as the writer of a volume.
type HandoverEnd string

const (
	// HandoverReleased: it let go of the volume, or was cut off with the end of its
	// generation.
	HandoverReleased HandoverEnd = "Released"
	// HandoverFenced: the storage backend cut it off.
	HandoverFenced HandoverEnd = "Fenced"
	// HandoverUnknown: it was not the last writer of the volume before the guest arrived,
	// or the backend does not know. The volume may then have contents that the guest's
	// memory does not know of.
	HandoverUnknown HandoverEnd = "Unknown"
)

// VolumeHandover is how a volume changed hands in a live migration.
type VolumeHandover struct {
	// Source is how the host that the guest left ended as the volume's writer.
	Source HandoverEnd `json:"source"`
	// Complete: that host said that every write the guest was told is done is in the
	// volume, so the volume matches the guest's memory. It is never set with Unknown.
	Complete bool `json:"complete"`
}

// LiveMigrationRefusal is why a volume does not allow a live migration.
type LiveMigrationRefusal string

const (
	// LiveMigrationRefusalClassDisallows: the VolumeClass forbids it.
	LiveMigrationRefusalClassDisallows LiveMigrationRefusal = "ClassDisallows"
	// LiveMigrationRefusalProviderLacksWriterHandoff: the VolumeClass allows it, but the
	// provider of the VolumePool cannot pass a volume from one host to another while the
	// VM runs. It does not report the capability eri.ectobase.dev/volume-writer-handoff.
	LiveMigrationRefusalProviderLacksWriterHandoff LiveMigrationRefusal = "ProviderLacksWriterHandoff"
	// LiveMigrationRefusalPoolUnknown: the VolumePool does not exist or could not be read.
	LiveMigrationRefusalPoolUnknown LiveMigrationRefusal = "PoolUnknown"
)

// Power is whether the VM should run.
type Power string

const (
	// PowerOn: the VM should run.
	PowerOn Power = "On"
	// PowerOff: the VM should be off. It keeps its host, its volumes and its interfaces.
	PowerOff Power = "Off"
)

// EvictionStrategy says who moves a Machine away from a host or cell that is drained. It
// is copied from the Machine.
type EvictionStrategy string

// EvictionStrategyExternal: a controller outside of ectobase does. Empty: ectobase does.
const EvictionStrategyExternal EvictionStrategy = "External"

// InstanceState is what the VM does, as its host reports it.
type InstanceState string

const (
	// InstanceStatePending: the VM is not there yet, or waits for a live migration.
	InstanceStatePending InstanceState = "Pending"
	// InstanceStateRunning: the VM runs.
	InstanceStateRunning InstanceState = "Running"
	// InstanceStateStopped: the VM is powered off.
	InstanceStateStopped InstanceState = "Stopped"
	// InstanceStateTerminated: the VM ended without being powered off.
	InstanceStateTerminated InstanceState = "Terminated"
	// InstanceStatePaused: the guest exists but stands still, since a live migration away
	// from its host failed. The host keeps trying to resume it.
	InstanceStatePaused InstanceState = "Paused"
)

// DeviceKind is a kind of network device that a network plugin can make for a VM.
type DeviceKind string

const (
	// DeviceKindTAP: a TAP device of the host's kernel.
	DeviceKindTAP DeviceKind = "TAP"
	// DeviceKindVhostUser: a vhost-user socket, behind which a process on the host moves
	// the packets.
	DeviceKindVhostUser DeviceKind = "VHOST_USER"
	// DeviceKindVF: a virtual function of an SR-IOV network card, passed through to the
	// VM.
	DeviceKindVF DeviceKind = "VF"
	// DeviceKindVDPA: a VDPA device: the card moves the packets, and the guest sees an
	// ordinary virtio device.
	DeviceKindVDPA DeviceKind = "VDPA"
	// DeviceKindMACVTAP: a macvtap device on top of a network device of the host.
	DeviceKindMACVTAP DeviceKind = "MACVTAP"
)

// NetworkPluginAttribute is one typed attribute of a network plugin. Exactly one field is
// set.
// +structType=atomic
type NetworkPluginAttribute struct {
	// String is a text.
	// +optional
	String *string `json:"string,omitempty"`
	// Int is a whole number.
	// +optional
	Int *int64 `json:"int,omitempty"`
	// Bool is true or false.
	// +optional
	Bool *bool `json:"bool,omitempty"`
	// Version is a semantic version, such as 1.4.0.
	// +optional
	Version *string `json:"version,omitempty"`
}

// NetworkPluginSelector is a condition that the network plugin of a host has to meet.
type NetworkPluginSelector struct {
	// CEL is an expression over the variable plugin, with plugin.name and
	// plugin.attributes.
	// +optional
	CEL *CELSelector `json:"cel,omitempty"`
}

// CELSelector is an expression in the Common Expression Language (CEL) that is true or
// false.
type CELSelector struct {
	// Expression is the text of it.
	Expression string `json:"expression"`
}
