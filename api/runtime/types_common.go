// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// Role is the role a MachineInstance plays for its Machine.
type Role string

const (
	RoleActive          Role = "Active"
	RoleMigrationTarget Role = "MigrationTarget"
	// RoleAssignment is central's instance of a Machine it handed to a cell:
	// it runs on no host. Its cell runs the Machine as executions, in the
	// epochs spec.delegation gives it.
	RoleAssignment Role = "Assignment"
	// RoleExecution is an instance a cell created of an assignment it holds,
	// at one epoch of its range: it runs the Machine on a host of the cell.
	RoleExecution Role = "Execution"
)

// GrantMode is the mode in which a grant is held.
type GrantMode string

const (
	GrantModeActive          GrantMode = "Active"
	GrantModeMigrationTarget GrantMode = "MigrationTarget"
)

// MachineReference identifies the Machine an instance realizes.
type MachineReference struct {
	Name string
	UID  types.UID
}

// HostReference names a Host incarnation: its name and the UID it had when
// the cell scheduler bound to it. A Host recreated under the same name is
// another incarnation (cell allocation and fencing design §4.14).
//
// Generation is the host's generation (Host status.hostGeneration.name) that the
// binding is of: what was given for the binding is over with it, also while the
// Host lives on under another one. It never changes in a binding.
type HostReference struct {
	Name       string
	UID        types.UID
	Generation string
}

// SameHost reports whether both name one Host incarnation, of whatever
// generations.
func (r HostReference) SameHost(o HostReference) bool { return r.Name == o.Name && r.UID == o.UID }

// StorageProviderReference names the VolumePool serving a volume grant, by
// name and UID: a pool recreated under the name is another provider.
type StorageProviderReference struct {
	Name string
	UID  types.UID
}

// NetworkPluginReference names the NetworkPlugin serving a network grant, by
// name and UID: the UID is one installation of the provider, so a plugin
// registered again under the name is another provider. A restart of the
// provider's process changes neither.
type NetworkPluginReference struct {
	Name string
	UID  types.UID
}

// HostBinding is the host its cell committed a grant to, as central records
// it: the cell's broker reports it from the cell copy's committed binding,
// and central admits it only from the assigned cell (spec.cellRef) and only
// for a host incarnation that cell lists (ComputeCell status.hosts).
// Central trusts the authenticated broker for the binding itself. A
// provider learns the host from here, never from the host.
type HostBinding struct {
	// Revision counts the grant's committed host bindings: 1 for the first,
	// and higher with every other one. One revision is one binding: nothing
	// else of it changes while the revision stands, and no revision is used
	// again. It is ordered against no epoch.
	Revision int64
	// HostRef is the host incarnation: another UID is another host.
	HostRef HostReference
	// InstanceUID is the UID of the central instance that holds the grant:
	// its spec.instanceUID.
	InstanceUID types.UID
	// MachineEpoch is that instance's spec.epoch, the Machine's. A volume
	// grant's own spec.epoch is its Volume's counter: the two are never
	// compared.
	MachineEpoch int64
}

// VolumeAuthorization is a provider's permission for one committed host
// binding of a volume grant to use the volume, with the credential that
// binding uses.
type VolumeAuthorization struct {
	// BindingRevision is the status.hostBinding revision it was given for.
	BindingRevision int64
	// HostRef is that binding's host incarnation. Its computelet stages the
	// volume only when both are its Host's.
	HostRef HostReference
	// Credential is the backend's credential of this grant and binding;
	// empty when the backend uses none. It is secret: never logged, and
	// delivered only to the cell, and there to the host, it was given for.
	Credential []byte
}

// EpochDelegation is the range of epochs a cell may use after the epoch of
// the object that carries it: spec.epoch+1 to UpToEpoch. The epoch itself is
// never used by anyone.
type EpochDelegation struct {
	// UpToEpoch is the last epoch of the range: spec.epoch+DelegatedEpochs.
	UpToEpoch int64
	// From names the assignment in another cell that has the Machine, and that a live
	// migration to this one comes from. The range is only prepared then: it gives no
	// right to write until this cell promotes the guest that arrived, which ends the
	// other one at the backend.
	From *DelegationSource
}

// DelegationSource is what a prepared range takes over from.
type DelegationSource struct {
	// AssignmentUID is the UID of the other assignment.
	AssignmentUID types.UID
	// GrantUID is, on a grant, the UID of the other assignment's grant of the same
	// volume or interface.
	GrantUID types.UID
}

// AssignmentReference names the assignment a cell's own object belongs to:
// the instance of role Assignment in the same namespace.
type AssignmentReference struct {
	Name string
	// UID is the central instance's UID, which is the identity of the
	// delegation at every backend: not that of the cell's copy.
	UID types.UID
}

// GrantAssignmentReference is an AssignmentReference of an execution's
// grant, with the assignment's grant it derives from.
type GrantAssignmentReference struct {
	Name string
	// UID is the central instance's UID (AssignmentReference).
	UID types.UID
	// GrantUID is the UID of the assignment's central grant of the same
	// volume or interface.
	GrantUID types.UID
	// FromGrantUID is, on a grant that receives a live migration from another cell,
	// the grant there that it takes over from (DelegationSource).
	FromGrantUID types.UID
}

// DelegationPhase is how far a delegation got. It only moves forward.
type DelegationPhase string

const (
	// DelegationPhasePreparing: not every backend holds the delegation yet;
	// nothing may run. An assignment without a phase is Preparing.
	DelegationPhasePreparing DelegationPhase = "Preparing"
	// DelegationPhaseActive: every backend holds it; the cell decides.
	DelegationPhaseActive DelegationPhase = "Active"
	// DelegationPhaseRevoking: central decided to end it. The cell starts
	// nothing more, but a backend may still hold it.
	DelegationPhaseRevoking DelegationPhase = "Revoking"
	// DelegationPhaseRevoked: every backend ended it for good.
	DelegationPhaseRevoked DelegationPhase = "Revoked"
)

// DelegatedSubjects is the record of what an assignment's delegation
// (status.delegation), or its execution (status.execution), has grants for,
// in the form its Fence takes them: spec.volumes and spec.network.plugins. A
// subject is recorded before its grant is created, and goes only once that
// grant is released at its backend, or a Complete Fence of its epoch names
// it. A grant that is not of an entry here (by epoch and base grant, never by
// name) is deleted. From the write that begins the fencing on, none is added. The
// Fence, Revoked and the next epoch go by this record, never by the grants
// that happen to exist.
type DelegatedSubjects struct {
	// Volumes are the volumes, each once. UpToEpoch is, of a delegation, the
	// end of the volume's range, its grant's epoch plus DelegatedEpochs; of an
	// execution, the epoch of its grant.
	Volumes []FenceVolume
	// Plugins are the interfaces, each once, by their network plugin.
	Plugins []FenceNetworkPlugin
}

// InstanceDelegationStatus is the state of an assignment's delegation over
// all its backends.
type InstanceDelegationStatus struct {
	// Phase is written by central. The broker delivers it to the cell's copy,
	// and nothing else of this status.
	Phase DelegationPhase
	// RevokeReason is the reason of the Fence that ends the delegation:
	// CellLost, Manual or Migration. It is set with Revoking, and never
	// changes. Empty with Revoking: the assignment is deleted, and the
	// release of its grants ends it; a Fence may still be needed, which then
	// sets it. On central's assignment only.
	RevokeReason FenceReason
	// Subjects is the record of the delegated subjects. Revoking freezes it.
	// Revoked without a RevokeReason needs it empty: all of it was released.
	// On central's assignment only.
	Subjects *DelegatedSubjects
}

// InstanceExecution is the cell's record of the execution that runs an
// assignment's Machine.
type InstanceExecution struct {
	// Epoch is the epoch of the current execution, in the assignment's
	// range. It only rises, and never goes: the cell moves the Machine by
	// raising it to the next unused one, once the epoch before is over: released,
	// with nothing left of it, or frozen (FenceReason) and its Fence Complete. At
	// the switchover of a live migration it becomes LastEpoch.
	Epoch int64
	// HostRef is the host the execution was last seen bound to: a report, as
	// decisions read the execution's own spec.hostRef. The write that sets
	// Release or FenceReason takes it from there a last time, and freezes it. If
	// Release found none, FenceReason may still name one: the execution was bound
	// while the release was written.
	HostRef *HostReference
	// Release, once set, ends the epoch for good: its execution and grants are
	// deleted, its host lets go of them, and the next epoch begins once nothing
	// is left. Nothing is made or bound for the epoch any more. Release,
	// Previous, FenceReason, Subjects, LastEpoch and Migration are on the cell's
	// copy only.
	Release *ExecutionRelease
	// Previous is how the epoch before this one ended, unset for the first.
	Previous *ExecutionEnd
	// EndHostGeneration is the cell's order to end the generation of HostRef, which
	// is lost (M5 contracts, 13.17): the epoch is frozen once the hostwatch
	// answered that it is over (status.endedHostGeneration). The cell takes the
	// order back if the host returns first. On the cell's copy only.
	EndHostGeneration bool
	// FenceReason, once set, freezes the epoch, and is the reason of the Fence
	// that is then made of this record: HostLost (of HostRef). That cuts off a
	// host that will not let go, also after a Release. No subject is added any
	// more and nothing is bound. It goes only with the next Epoch.
	FenceReason FenceReason
	// Subjects is the record of the execution's subjects, at Epoch.
	Subjects *DelegatedSubjects
	// LastEpoch is the last epoch that the cell used, while that is above Epoch: a
	// live migration goes there, or did not get there. Backends may have heard of
	// it, and refuse an epoch that was released once, so the next one is above it.
	LastEpoch int64
	// Migration is the live migration that is under way, to LastEpoch. Until it ends
	// nothing changes in Subjects, and it ends with the epoch.
	Migration *ExecutionMigrationStatus
	// Handover is the cell's part in a live migration from or to another cell. The
	// broker reports it to central.
	Handover *ExecutionHandover
}

// Responsibility says who has a Machine: who may start it, and recovers it.
type Responsibility struct {
	// Name is the cell, or "central"; empty while the Machine changes hands.
	Name string
	// MovingTo is the cell the Machine goes to, until that has it or it stays.
	MovingTo string
	// SinceEpoch is the first epoch that the one responsible may run, and Since when
	// that began.
	SinceEpoch int64
	Since      *metav1.Time
}

// HandoverState is how far a cell is with its part of a live migration between cells.
type HandoverState string

// The source's cell gives the Machine up before it sends the guest: from Sending on it
// starts no other run of it, until the source's host says for good that the guest
// stayed. The target's cell has the Machine once the backend of its first disk (its
// first interface, if it has none) promoted it there.
const (
	// HandoverSending: the source's host may have been told to send the guest.
	HandoverSending HandoverState = "Sending"
	// HandoverStayed: the guest was not sent, and never will be. The cell goes on.
	HandoverStayed HandoverState = "Stayed"
	// HandoverLeft: the guest left, as the source's host says. The cell never runs the
	// Machine again.
	HandoverLeft HandoverState = "Left"
	// HandoverLost: the epoch ended without that word, say as the source's host was
	// lost. Nobody in the cell knows where the guest is, and the cell never runs the
	// Machine again.
	HandoverLost HandoverState = "Lost"
	// HandoverReceiving: the target is there for the guest, or will be.
	HandoverReceiving HandoverState = "Receiving"
	// HandoverNoGuest: the cell has no guest to go on with. It still takes over if a
	// promotion that was sent before arrives.
	HandoverNoGuest HandoverState = "NoGuest"
	// HandoverTookOver: the Machine is this cell's.
	HandoverTookOver HandoverState = "TookOver"
)

// ExecutionHandover is a cell's part in a live migration between cells.
type ExecutionHandover struct {
	AttemptID string
	State     HandoverState
	// Endpoint is where the target waits for the guest.
	Endpoint string
	// Message says why the state is Stayed, Lost or NoGuest.
	Message string
}

// ExecutionMigrationStatus is a live migration of a delegated Machine inside its
// cell. The source, the execution of Epoch, runs the Machine until its host says for
// good that the guest left it (spec and status of its migration, as in central's);
// the target is the execution of LastEpoch.
type ExecutionMigrationStatus struct {
	// AttemptID is the attempt that the target receives, and the source's host is
	// asked about.
	AttemptID string
	StartedAt metav1.Time
	// HandedOff is the endpoint of the target, once the source may have been told to
	// go there. From then on only the source's word ends the migration.
	HandedOff string
	// RollingBack is why the migration is given up. If the guest left all the same,
	// the Machine goes on at LastEpoch.
	RollingBack string
}

// ExecutionEndReason is why the epoch of an execution ended.
type ExecutionEndReason string

const (
	// ExecutionHostLost: its host was lost, and a Fence cut it off.
	ExecutionHostLost ExecutionEndReason = "HostLost"
	// ExecutionMigration: the Machine left a host that is drained.
	ExecutionMigration ExecutionEndReason = "Migration"
	// ExecutionTerminated: its machine ended on a host that is alive.
	ExecutionTerminated ExecutionEndReason = "Terminated"
	// ExecutionBindingChanged: one of its grants never becomes usable for it:
	// its backend has another binding or a later epoch on record.
	ExecutionBindingChanged ExecutionEndReason = "BindingChanged"
)

// ExecutionRelease is the end of an epoch by its own host, without a Fence.
type ExecutionRelease struct {
	// Reason is Migration, Terminated or BindingChanged.
	Reason ExecutionEndReason
	Since  metav1.Time
}

// ExecutionEnd is an epoch that is over.
type ExecutionEnd struct {
	Reason ExecutionEndReason
	// EndedAt is when it was released, or its Fence was made.
	EndedAt metav1.Time
	// AdvancedAt is when the epoch after it began.
	AdvancedAt metav1.Time
	// DurableWrites is, after a live migration, what the source's host said of the
	// guest's writes: every one that the guest was told is done is at the storage.
	DurableWrites bool
}

// LocalObjectReference references an object by name in the same namespace.
type LocalObjectReference struct {
	Name string
}

// TypedObjectReference references an object of any group in the same namespace.
type TypedObjectReference struct {
	APIGroup string
	Kind     string
	Name     string
}

// EmptyDiskSource is host-local scratch space that lives as long as the instance.
type EmptyDiskSource struct {
	Size *resource.Quantity
}

// RecoveryPolicy is what the lifecycle controller does with an instance whose
// host or cell is lost. It mirrors the compute group's.
type RecoveryPolicy string

const (
	RecoveryPolicyFenceAndRecover RecoveryPolicy = "FenceAndRecover"
	RecoveryPolicyWait            RecoveryPolicy = "Wait"
	RecoveryPolicyManual          RecoveryPolicy = "Manual"
)

// InstanceRecovery is the recovery an instance's class asked for.
type InstanceRecovery struct {
	Policy RecoveryPolicy
}

// MigrationMode is a mode an instance's class allows it to migrate in. It
// mirrors the compute group's Live and Offline.
type MigrationMode string

const (
	MigrationModeLive    MigrationMode = "Live"
	MigrationModeOffline MigrationMode = "Offline"
)

// InstanceClassMigration is how the class of an instance lets it migrate.
type InstanceClassMigration struct {
	// Modes are the modes allowed; none means never.
	Modes []MigrationMode
}

// InstanceMigrationPhase is the phase of a migration a source host reports,
// mirroring the ERI MigrationPhase.
type InstanceMigrationPhase string

const (
	InstanceMigrationRunning   InstanceMigrationPhase = "Running"
	InstanceMigrationSucceeded InstanceMigrationPhase = "Succeeded"
	InstanceMigrationFailed    InstanceMigrationPhase = "Failed"
	InstanceMigrationCancelled InstanceMigrationPhase = "Cancelled"
	// InstanceMigrationCancelRequested: CancelMigration asked the transfer
	// to stop, and it has not stopped yet. It is not an outcome.
	InstanceMigrationCancelRequested InstanceMigrationPhase = "CancelRequested"
)

// InstanceClass is the machine class an instance was resolved with.
type InstanceClass struct {
	Name      string
	Resources corev1.ResourceList
	// Recovery is the class's recovery, copied with its resources; nil means
	// FenceAndRecover.
	Recovery *InstanceRecovery
	// Migration is the class's migration, copied with its resources; nil
	// allows Live and Offline.
	Migration *InstanceClassMigration
}

// GrantPhase is a grant's progress through the provider pipeline.
type GrantPhase string

const (
	// GrantPhasePending: the provider has not constrained the grant yet.
	GrantPhasePending GrantPhase = "Pending"
	// GrantPhaseConstrained: the provider declared where it can realize the grant.
	GrantPhaseConstrained GrantPhase = "Constrained"
	// GrantPhaseReady: the provider committed the grant on its pool and wrote its context.
	GrantPhaseReady GrantPhase = "Ready"
)

// HandoverEnd is how a live migration's source ended as a volume's holder.
type HandoverEnd string

const (
	// HandoverReleased: its host let go of the volume.
	HandoverReleased HandoverEnd = "Released"
	// HandoverFenced: the storage backend cut it off.
	HandoverFenced HandoverEnd = "Fenced"
	// HandoverUnknown: it was not the volume's last writer before the target, or
	// the backend names none. The volume may hold what the guest's memory does
	// not know of, whatever is said of the source's own writes.
	HandoverUnknown HandoverEnd = "Unknown"
)

// VolumeHandover is how a live migration's source gave a volume up.
type VolumeHandover struct {
	Source HandoverEnd
	// Complete: the source's host said that every write its guest was told is
	// done is in the volume, so that the guest's memory matches it. Never with
	// Unknown.
	Complete bool
}

// LiveMigrationRefusal is why a volume grant cannot be held from two hosts
// by a live migration (VolumeAttachmentStatus.LiveMigrationRefusal).
type LiveMigrationRefusal string

const (
	// LiveMigrationRefusalClassDisallows: the Volume's VolumeClass does not
	// allow live migration (policy), whatever its provider supports.
	LiveMigrationRefusalClassDisallows LiveMigrationRefusal = "ClassDisallows"
	// LiveMigrationRefusalProviderLacksWriterHandoff: the class allows it,
	// but the Volume's pool does not report the writer-handoff capability:
	// its VolumeRuntime does not advertise
	// eri.ectobase.dev/volume-writer-handoff.
	LiveMigrationRefusalProviderLacksWriterHandoff LiveMigrationRefusal = "ProviderLacksWriterHandoff"
	// LiveMigrationRefusalPoolUnknown: the Volume's pool is not known or
	// cannot be read, so no capability of it is.
	LiveMigrationRefusalPoolUnknown LiveMigrationRefusal = "PoolUnknown"
)

// Power is the desired power state of an instance.
type Power string

const (
	PowerOn  Power = "On"
	PowerOff Power = "Off"
)

// InstanceState is an instance's observed lifecycle state, mirroring the ERI MachineState.
type InstanceState string

const (
	InstanceStatePending    InstanceState = "Pending"
	InstanceStateRunning    InstanceState = "Running"
	InstanceStateStopped    InstanceState = "Stopped"
	InstanceStateTerminated InstanceState = "Terminated"
	// InstanceStatePaused: its guest exists and stands still since a live
	// migration from its host failed. The host gets it to run again.
	InstanceStatePaused InstanceState = "Paused"
)

// DeviceKind is a kind of network device: the ERI DeviceKind's name
// without its DEVICE_KIND_ prefix (one of capability.DeviceKindNames,
// which validation checks against).
type DeviceKind string

const (
	DeviceKindTAP       DeviceKind = "TAP"
	DeviceKindVhostUser DeviceKind = "VHOST_USER"
	DeviceKindVF        DeviceKind = "VF"
	DeviceKindVDPA      DeviceKind = "VDPA"
	DeviceKindMACVTAP   DeviceKind = "MACVTAP"
)

// NetworkPluginAttribute is one typed attribute of a network plugin:
// exactly one field is set (as DRA's DeviceAttribute).
type NetworkPluginAttribute struct {
	String *string
	Int    *int64
	Bool   *bool
	// Version is a semantic version (semver 2.0.0).
	Version *string
}

// NetworkPluginSelector selects a host's network plugin.
type NetworkPluginSelector struct {
	// CEL is an expression over the variable plugin (plugin.name,
	// plugin.attributes); it must be true for the plugin.
	CEL *CELSelector
}

// CELSelector is a CEL expression that evaluates to bool.
type CELSelector struct {
	Expression string
}

// AnnotationPlacedAt is when central's scheduler committed an instance to
// its cell (RFC 3339, the controller manager's clock), written in the same
// apply as spec.cellRef and never changed: the lifecycle controller's
// PlacedBeforeLost compares it with the cell's Lost time (cell-controllers
// spec §3.4, plan A D-A9).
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
// goes, by name or by UID (cell-controllers spec §3.4: grants and
// instances move between cells only as new objects of a new epoch).
func validateCellRefSetOnce(cur, old *CellObjectReference, p *field.Path) field.ErrorList {
	if old == nil {
		return nil
	}
	if cur == nil || *cur != *old {
		return field.ErrorList{field.Forbidden(p, "is set once and never changes")}
	}
	return nil
}

// validateInstanceUID: a grant names its instance's UID (cell-controllers
// spec §12, plan A D-A7).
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

// LabelCell carries the name of the cell an instance or grant is placed
// on: an index label derived from spec.cellRef, which is authoritative
// (cell-controllers spec §3.4). Brokers and cell principals select by it;
// the central boundary decides on spec.cellRef, by name and UID.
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

// LabelCentralUID, on a cell copy, carries the UID of its central original.
// An object a cell created itself (an execution, its grants, its Fences) has
// none.
const LabelCentralUID = "runtime.ectobase.dev/central-uid"

// FinalizerDelegation is described at v1alpha1.FinalizerDelegation.
const FinalizerDelegation = "runtime.ectobase.dev/delegation"

// LabelMachineUID carries the UID of the Machine a runtime object realizes.
const LabelMachineUID = "runtime.ectobase.dev/machine-uid"

// LabelHost, on a cell instance copy, carries the host the cell
// scheduler bound it to; on a grant copy, its owner's host.
const LabelHost = "runtime.ectobase.dev/host"

// LabelEndHostGeneration, on a MachineInstance, orders the end of a generation of
// its host, by name: the instance is to be fenced, and the host is lost. The
// hostwatch answers in status.endedHostGeneration. Until then no Fence may name the
// host as lost.
const LabelEndHostGeneration = "runtime.ectobase.dev/end-host-generation"

// AnnotationHostUID, on a cell grant copy, carries the UID of the
// Host incarnation its host label names (cell allocation and fencing design
// §4.14).
const AnnotationHostUID = "runtime.ectobase.dev/host-uid"

// validateHostUIDFrozen: G-frozen (cell allocation and fencing design
// §4.5). A grant copy's host-uid annotation does not change while the copy
// carries the host label, which names the same incarnation.
func validateHostUIDFrozen(cur, old map[string]string, curLabels, oldLabels map[string]string) field.ErrorList {
	if oldLabels[LabelHost] == "" || curLabels[LabelHost] == "" || cur[AnnotationHostUID] == old[AnnotationHostUID] {
		return nil
	}
	return field.ErrorList{field.Forbidden(field.NewPath("metadata", "annotations").Key(AnnotationHostUID),
		"never changes while the grant copy carries the host label: they name one Host incarnation")}
}
