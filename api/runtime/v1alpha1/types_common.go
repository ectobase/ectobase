// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

// Role is the role a MachineInstance plays for its Machine.
type Role string

const (
	// RoleActive is the instance that runs the Machine.
	RoleActive Role = "Active"
	// RoleMigrationTarget is the instance a live migration moves the Machine to.
	RoleMigrationTarget Role = "MigrationTarget"
)

// GrantMode is the mode in which a grant is held.
type GrantMode string

const (
	GrantModeActive          GrantMode = "Active"
	GrantModeMigrationTarget GrantMode = "MigrationTarget"
)

// MachineReference identifies the Machine an instance realizes.
type MachineReference struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

// HostReference names a Host incarnation: its name and the UID it had when
// the cell scheduler bound to it. A Host recreated under the same name is
// another incarnation (cell allocation and fencing design §4.14).
type HostReference struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

// StorageProviderReference names the VolumePool serving a volume grant, by
// name and UID: a pool recreated under the name is another provider.
type StorageProviderReference struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

// NetworkPluginReference names the NetworkPlugin serving a network grant, by
// name and UID: the UID is one installation of the provider, so a plugin
// registered again under the name is another provider. A restart of the
// provider's process changes neither.
type NetworkPluginReference struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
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
	Revision int64 `json:"revision"`
	// HostRef is the host incarnation: another UID is another host.
	HostRef HostReference `json:"hostRef"`
	// InstanceUID is the UID of the central instance that holds the grant:
	// its spec.instanceUID.
	InstanceUID types.UID `json:"instanceUID"`
	// MachineEpoch is that instance's spec.epoch, the Machine's. A volume
	// grant's own spec.epoch is its Volume's counter: the two are never
	// compared.
	MachineEpoch int64 `json:"machineEpoch"`
}

// VolumeAuthorization is a provider's permission for one committed host
// binding of a volume grant to use the volume, with the credential that
// binding uses.
type VolumeAuthorization struct {
	// BindingRevision is the status.hostBinding revision it was given for.
	BindingRevision int64 `json:"bindingRevision"`
	// HostRef is that binding's host incarnation. Its computelet stages the
	// volume only when both are its Host's.
	HostRef HostReference `json:"hostRef"`
	// Credential is the backend's credential of this grant and binding;
	// empty when the backend uses none. It is secret: never logged, and
	// delivered only to the cell, and there to the host, it was given for.
	// +optional
	Credential []byte `json:"credential,omitempty"`
}

// LocalObjectReference references an object by name in the same namespace.
type LocalObjectReference struct {
	Name string `json:"name"`
}

// TypedObjectReference references an object of any group in the same namespace.
type TypedObjectReference struct {
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	Kind     string `json:"kind"`
	Name     string `json:"name"`
}

// EmptyDiskSource is host-local scratch space that lives as long as the instance.
type EmptyDiskSource struct {
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
}

// RecoveryPolicy is what the lifecycle controller does with an instance whose
// host or cell is lost. It mirrors the compute group's.
type RecoveryPolicy string

const (
	// RecoveryPolicyFenceAndRecover fences the lost epoch, then advances. An
	// empty policy means this.
	RecoveryPolicyFenceAndRecover RecoveryPolicy = "FenceAndRecover"
	// RecoveryPolicyWait fences the lost epoch, then waits for an operator.
	RecoveryPolicyWait RecoveryPolicy = "Wait"
	// RecoveryPolicyManual waits for an operator before anything else.
	RecoveryPolicyManual RecoveryPolicy = "Manual"
)

// InstanceRecovery is the recovery an instance's class asked for.
type InstanceRecovery struct {
	// +optional
	Policy RecoveryPolicy `json:"policy,omitempty"`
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
	// +optional
	// +listType=set
	Modes []MigrationMode `json:"modes,omitempty"`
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
	Name      string              `json:"name"`
	Resources corev1.ResourceList `json:"resources"`
	// Recovery is the class's recovery, copied with its resources; nil means
	// FenceAndRecover.
	// +optional
	Recovery *InstanceRecovery `json:"recovery,omitempty"`
	// Migration is the class's migration, copied with its resources; nil
	// allows Live and Offline.
	// +optional
	Migration *InstanceClassMigration `json:"migration,omitempty"`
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
	// PowerOn: the machine runs.
	PowerOn Power = "On"
	// PowerOff: the machine exists but is stopped.
	PowerOff Power = "Off"
)

// InstanceState is an instance's observed lifecycle state, mirroring the ERI MachineState.
type InstanceState string

const (
	InstanceStatePending    InstanceState = "Pending"
	InstanceStateRunning    InstanceState = "Running"
	InstanceStateStopped    InstanceState = "Stopped"
	InstanceStateTerminated InstanceState = "Terminated"
)

// DeviceKind is a kind of network device: the ERI DeviceKind's name
// without its DEVICE_KIND_ prefix.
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
// +structType=atomic
type NetworkPluginAttribute struct {
	// +optional
	String *string `json:"string,omitempty"`
	// +optional
	Int *int64 `json:"int,omitempty"`
	// +optional
	Bool *bool `json:"bool,omitempty"`
	// Version is a semantic version (semver 2.0.0).
	// +optional
	Version *string `json:"version,omitempty"`
}

// NetworkPluginSelector selects a host's network plugin.
type NetworkPluginSelector struct {
	// CEL is an expression over the variable plugin (plugin.name,
	// plugin.attributes); it must be true for the plugin.
	// +optional
	CEL *CELSelector `json:"cel,omitempty"`
}

// CELSelector is a CEL expression that evaluates to bool.
type CELSelector struct {
	Expression string `json:"expression"`
}
