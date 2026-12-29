// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	corev1 "k8s.io/api/core/v1"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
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
	GrantModeActive          GrantMode = "Active"
	GrantModeMigrationTarget GrantMode = "MigrationTarget"
)

// MachineReference names a Machine in the same namespace.
type MachineReference struct {
	Name string
	UID  types.UID
}

// HostReference names a Host by name and UID, and its generation. A Host that is created
// again under the same name is another Host.
type HostReference struct {
	Name       string
	UID        types.UID
	Generation string
}

// SameHost reports whether both name one Host incarnation, of whatever
// generations.
func (r HostReference) SameHost(o HostReference) bool { return r.Name == o.Name && r.UID == o.UID }

// StorageProviderReference names the VolumePool that serves a volume. A pool that is
// created again under the same name is another one.
type StorageProviderReference struct {
	Name string
	UID  types.UID
}

// NetworkPluginReference names the NetworkPlugin that serves an interface. A plugin that
// is registered again under the same name is another one. A restart of the provider
// changes neither name nor UID.
type NetworkPluginReference struct {
	Name string
	UID  types.UID
}

// HostBinding says which host a grant of an execution is bound to. The cell controller
// manager writes it in the cell, and the provider reads there which host it is to serve.
// It is not in central.
type HostBinding struct {
	// Revision counts the bindings of the grant, from 1. Whatever else changes in a
	// binding gets a higher revision, and none is used twice. It has nothing to do with an
	// epoch.
	Revision int64
	// HostRef is the host.
	HostRef HostReference
	// InstanceUID is the UID of the instance that holds the grant.
	InstanceUID types.UID
	// MachineEpoch is the spec.epoch of that instance. The spec.epoch of a
	// VolumeAttachment counts for its Volume, so the two are never compared.
	MachineEpoch int64
}

// VolumeAuthorization is a storage provider's permission for one host binding of a grant
// to use the volume.
type VolumeAuthorization struct {
	// BindingRevision is the revision of the status.hostBinding that it was given for.
	BindingRevision int64
	// HostRef is the host of that binding. The host uses the volume only if the revision
	// and the host are its own.
	HostRef HostReference
	// Credential is what the host logs in to the storage backend with. It is empty if the
	// backend needs none. It is secret, and only for this host.
	Credential []byte
}

// EpochDelegation is the range of epochs that a cell may use: from spec.epoch+1 of the
// object that has it, to upToEpoch. Nobody ever uses spec.epoch itself.
type EpochDelegation struct {
	// UpToEpoch is the last epoch of the range: spec.epoch+1000.
	UpToEpoch int64
	// From names the assignment in another cell from which a live migration to this one
	// comes. The range is then only prepared: it gives no right to write until this cell
	// runs the guest that arrived. That ends the other cell's range at the backend.
	From *DelegationSource
	// Withdrawn: central takes the prepared range back, before anybody took over with it.
	// The backend refuses that if this cell has the Machine by then. Only grants have it,
	// and it is the only field here that changes.
	Withdrawn bool
}

// DelegationSource is what a prepared range takes over from.
type DelegationSource struct {
	// AssignmentUID is the UID of the assignment in the other cell.
	AssignmentUID types.UID
	// GrantUID is, on a grant, the UID of that assignment's grant for the same volume or
	// interface.
	GrantUID types.UID
}

// AssignmentReference names the assignment that an object of a cell belongs to, in the
// same namespace.
type AssignmentReference struct {
	Name string
	// UID of the assignment in central, not of its copy in the cell. The backends know the
	// delegation by it.
	UID types.UID
}

// GrantAssignmentReference names the assignment that a grant of an execution belongs to,
// and the assignment's grant that it comes from.
type GrantAssignmentReference struct {
	Name string
	// UID of the assignment in central, not of its copy in the cell.
	UID types.UID
	// GrantUID is the UID of the assignment's grant for the same volume or interface in
	// central.
	GrantUID types.UID
	// FromGrantUID is, on a grant that receives a live migration from another cell, the
	// UID of the grant there that it takes over from.
	FromGrantUID types.UID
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
	Volumes []FenceVolume
	// Plugins are the interfaces, each once, sorted by their network plugin. upToEpoch is as
	// for a volume.
	Plugins []FenceNetworkPlugin
}

// InstanceDelegationStatus is the state of an assignment's delegation at all of its
// backends.
type InstanceDelegationStatus struct {
	// Phase is how far the delegation is. Central writes it, and the cell agent copies it to
	// the cell. The other fields are in central only.
	Phase DelegationPhase
	// RevokeReason is the reason of the Fence that ends the delegation: CellLost or
	// Manual. It is set in the phase Revoking and never changes.
	//
	// If it is empty in that phase, no Fence is needed so far: the delegation ends with
	// the release of its grants. If that is not enough, central makes a Fence and sets the
	// reason then.
	RevokeReason FenceReason
	// Subjects are the volumes and interfaces of the delegation. From Revoking on nothing
	// is added. If the delegation ended without a Fence, all of them were released and the
	// record is empty.
	Subjects *DelegatedSubjects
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
	Epoch int64
	// HostRef is the host that the execution was last seen on. Once release or fenceReason
	// is set it no longer changes, but for this: if no host was known at the release, one
	// that turns up afterwards is still recorded.
	HostRef *HostReference
	// Release, once set, ends the epoch for good. Its execution and grants are deleted,
	// its host lets go of them, and the next epoch begins once nothing is left.
	//
	// After the reason NoRoom no further epoch begins. The cell agent reports it to central,
	// which ends the range and places the Machine anew.
	Release *ExecutionRelease
	// Previous is how the epoch before this one ended. It is not set for the first one.
	Previous *ExecutionEnd
	// FenceReason, once set, says that the epoch is cut off by a Fence, and why. It goes
	// only with the next epoch.
	//
	//   - HostLost: the host is lost and will not let go.
	//   - ReleaseUnsure: the host is alive. It let go without knowing whether every write
	//     arrived, or did not let go in time.
	FenceReason FenceReason
	// Subjects are the volumes and interfaces that the execution has grants for.
	Subjects *DelegatedSubjects
	// LastEpoch is the last epoch that the cell used, if that is above epoch: a live
	// migration goes there, or did not get there. The next epoch is above it, since a
	// backend may already know it.
	LastEpoch int64
	// Migration is the live migration within the cell that is under way, to lastEpoch.
	Migration *ExecutionMigrationStatus
	// Handover is this cell's part in a live migration from or to another cell.
	Handover *ExecutionHandover
	// MissingWrites names the volumes that may lack their last writes, each with the
	// latest epoch that ended so. An entry stays as long as the assignment, so that
	// central still learns of it after it was away.
	MissingWrites []MissingWrites
}

// MissingWrites is a volume that may lack writes that its guest was told are done: the
// host did not confirm that all of them arrived, and was cut off.
type MissingWrites struct {
	VolumeUID types.UID
	// Epoch is the epoch of the Volume that ended so.
	Epoch int64
	// Host is that host. It is empty if the guest came from another cell, so that this one
	// does not know it.
	Host string
}

// Responsibility says who has a Machine: who may start it, and who recovers it.
type Responsibility struct {
	// Name of the cell, or "central". It is empty while the Machine changes hands.
	Name string
	// MovingTo is the cell that the Machine is moving to. It goes once that cell has the
	// Machine, or the Machine stays.
	MovingTo string
	// SinceEpoch is the first epoch that the one responsible may run.
	SinceEpoch int64
	Since      *metav1.Time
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
	AttemptID string
	State     HandoverState
	// Endpoint is where the receiving host waits for the guest.
	Endpoint string
	// Message says why the state is Stayed, Lost or NoGuest.
	Message string
}

// ExecutionMigrationStatus is a live migration inside a cell. The source is the execution
// at status.execution.epoch. It runs the VM until its host says for good that the guest
// has left. The target is the instance at lastEpoch.
type ExecutionMigrationStatus struct {
	// AttemptID names the attempt.
	AttemptID string
	StartedAt metav1.Time
	// HandedOff is the endpoint of the target. It is set before the source is told to go
	// there. From then on only the word of the source's host ends the attempt.
	HandedOff string
	// RollingBack is why the attempt is given up. If the guest has left all the same, the
	// Machine goes on at the target.
	RollingBack string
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
	Reason ExecutionEndReason
	Since  metav1.Time
}

// ExecutionEnd is how an epoch ended.
type ExecutionEnd struct {
	Reason ExecutionEndReason
	// EndedAt is when its host was told to let go, or its Fence was made.
	EndedAt metav1.Time
	// AdvancedAt is when the next epoch began.
	AdvancedAt metav1.Time
	// DurableWrites is, after a live migration, the word of the host that the guest left:
	// every write that the guest was told is done is in the volumes.
	DurableWrites bool
	// HostRef is the host it had, if any. After MemoryDropped it is the host that the
	// guest arrived at, and the next execution prefers that one.
	HostRef *HostReference
}

// LocalObjectReference names an object in the same namespace.
type LocalObjectReference struct {
	Name string
}

// TypedObjectReference names an object of any kind in the same namespace.
type TypedObjectReference struct {
	APIGroup string
	Kind     string
	Name     string
}

// MigrationMode is a way in which a Machine may move to another host.
type MigrationMode string

const (
	MigrationModeLive    MigrationMode = "Live"
	MigrationModeOffline MigrationMode = "Offline"
)

// InstanceClassMigration is how the MachineClass allows its Machines to move.
type InstanceClassMigration struct {
	// Modes that are allowed. An empty list means none.
	Modes []MigrationMode
}

// InstanceMigrationPhase is how far a live migration is, as the host that the guest leaves
// reports it.
type InstanceMigrationPhase string

const (
	InstanceMigrationRunning   InstanceMigrationPhase = "Running"
	InstanceMigrationSucceeded InstanceMigrationPhase = "Succeeded"
	InstanceMigrationFailed    InstanceMigrationPhase = "Failed"
	InstanceMigrationCancelled InstanceMigrationPhase = "Cancelled"
	// InstanceMigrationCancelRequested: the transfer was told to stop and has not stopped
	// yet. It can still end in any other phase.
	InstanceMigrationCancelRequested InstanceMigrationPhase = "CancelRequested"
)

// InstanceClass is what the MachineClass said when the instance was created.
type InstanceClass struct {
	Name      string
	Resources corev1.ResourceList
	// Migration is how the VM may move. If it is not set, both Live and Offline are
	// allowed.
	Migration *InstanceClassMigration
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
	Source HandoverEnd
	// Complete: that host said that every write the guest was told is done is in the
	// volume, so the volume matches the guest's memory. It is never set with Unknown.
	Complete bool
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
	PowerOn  Power = "On"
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
	InstanceStatePending    InstanceState = "Pending"
	InstanceStateRunning    InstanceState = "Running"
	InstanceStateStopped    InstanceState = "Stopped"
	InstanceStateTerminated InstanceState = "Terminated"
	// InstanceStatePaused: the guest exists but stands still, since a live migration away
	// from its host failed. The host keeps trying to resume it.
	InstanceStatePaused InstanceState = "Paused"
)

// DeviceKind is a kind of network device that a network plugin can make for a VM.
type DeviceKind string

const (
	DeviceKindTAP       DeviceKind = "TAP"
	DeviceKindVhostUser DeviceKind = "VHOST_USER"
	DeviceKindVF        DeviceKind = "VF"
	DeviceKindVDPA      DeviceKind = "VDPA"
	DeviceKindMACVTAP   DeviceKind = "MACVTAP"
)

// NetworkPluginAttribute is one typed attribute of a network plugin. Exactly one field is
// set.
type NetworkPluginAttribute struct {
	String *string
	Int    *int64
	Bool   *bool
	// Version is a semantic version, such as 1.4.0.
	Version *string
}

// NetworkPluginSelector is a condition that the network plugin of a host has to meet.
type NetworkPluginSelector struct {
	// CEL is an expression over the variable plugin, with plugin.name and
	// plugin.attributes.
	CEL *CELSelector
}

// CELSelector is an expression in the Common Expression Language (CEL) that is true or
// false.
type CELSelector struct {
	Expression string
}

// AnnotationPlacedAt is the time at which central's scheduler placed an instance on its
// cell (RFC 3339). It is written together with spec.cellRef and never changes. Central
// compares it with the time at which a cell was lost.
const AnnotationPlacedAt = "runtime.ectobase.dev/placed-at"

// validateCellRef: a cell assignment names its ComputeCell by name and UID
// (direct cell placement: the UID is the committed identity, so a cell
// recreated under the name is never the assignee).
func validateCellRef(ref *CellObjectReference, p *field.Path) field.ErrorList {
	if ref == nil {
		return nil
	}
	var errs field.ErrorList
	if ref.Name == "" {
		errs = append(errs, field.Required(p.Child("name"), ""))
	} else {
		for _, msg := range apimachineryvalidation.NameIsDNSLabel(ref.Name, false) {
			errs = append(errs, field.Invalid(p.Child("name"), ref.Name, msg))
		}
	}
	if ref.UID == "" {
		errs = append(errs, field.Required(p.Child("uid"), "the cell's UID"))
	}
	return errs
}

// validateCellRefSetOnce: a cell assignment, once set, never changes or
// goes, by name or by UID: grants and
// instances move between cells only as new objects of a new epoch.
func validateCellRefSetOnce(cur, old *CellObjectReference, p *field.Path) field.ErrorList {
	if old == nil {
		return nil
	}
	if cur == nil || *cur != *old {
		return field.ErrorList{field.Forbidden(p, "is set once and never changes")}
	}
	return nil
}

// validateInstanceUID: a grant names its instance's UID.
func validateInstanceUID(uid types.UID) field.ErrorList {
	if uid == "" {
		return field.ErrorList{field.Required(field.NewPath("spec", "instanceUID"), "a grant names its instance's UID")}
	}
	return nil
}

// validateInstanceImmutable: a grant's instance, by name and UID, never
// changes.
func validateInstanceImmutable(name, oldName string, uid, oldUID types.UID) field.ErrorList {
	spec := field.NewPath("spec")
	errs := apimachineryvalidation.ValidateImmutableField(name, oldName, spec.Child("instanceName"))
	return append(errs, apimachineryvalidation.ValidateImmutableField(uid, oldUID, spec.Child("instanceUID"))...)
}

// LabelCell has the name of the cell that an instance or grant is placed on. The agent of
// the cell selects by it.
const LabelCell = "runtime.ectobase.dev/cell"

// validateCellLabel: the cell label is derived from spec.cellRef, so it is
// absent or the cellRef's name. With cellRef set once, a label once set
// can be removed and restored (the scheduler restores a lost one), never
// changed. A label naming another cell would make the central boundary
// deny either cell everything that lists or watches it. The reference
// itself names a cell by name and UID (validateCellRef).
func validateCellLabel(labels map[string]string, ref *CellObjectReference) field.ErrorList {
	errs := validateCellRef(ref, field.NewPath("spec", "cellRef"))
	label, ok := labels[LabelCell]
	if !ok || (ref != nil && label == ref.Name) {
		return errs
	}
	return append(errs, field.Invalid(field.NewPath("metadata", "labels").Key(LabelCell), label, "is derived from spec.cellRef: absent, or its name"))
}

// LabelCentralUID, on a copy in a cell, has the UID of its original in central.
const LabelCentralUID = "runtime.ectobase.dev/central-uid"

// FinalizerDelegation is described at v1alpha1.FinalizerDelegation.
const FinalizerDelegation = "runtime.ectobase.dev/delegation"

const (
	// AnnotationForceDelete is described at v1alpha1.AnnotationForceDelete.
	AnnotationForceDelete = "runtime.ectobase.dev/force-delete"
	// FinalizerHost is described at v1alpha1.FinalizerHost.
	FinalizerHost = "runtime.ectobase.dev/host-cut-off"
)

// LabelMachineUID has the UID of the Machine that a runtime object belongs to.
const LabelMachineUID = "runtime.ectobase.dev/machine-uid"

// LabelHost, on an object in a cell, has the host that it is bound to. The computelet of
// the host selects by it.
const LabelHost = "runtime.ectobase.dev/host"

// AnnotationHostUID, on a grant or a Fence in a cell, has the UID of the Host that the
// label runtime.ectobase.dev/host names. Both are set and removed together.
const AnnotationHostUID = "runtime.ectobase.dev/host-uid"

// validateHostUIDFrozen: a grant copy's host-uid annotation does not change while the copy
// carries the host label, which names the same incarnation.
func validateHostUIDFrozen(cur, old map[string]string, curLabels, oldLabels map[string]string) field.ErrorList {
	if oldLabels[LabelHost] == "" || curLabels[LabelHost] == "" || cur[AnnotationHostUID] == old[AnnotationHostUID] {
		return nil
	}
	return field.ErrorList{field.Forbidden(field.NewPath("metadata", "annotations").Key(AnnotationHostUID),
		"never changes while the grant copy carries the host label: they name one Host incarnation")}
}
