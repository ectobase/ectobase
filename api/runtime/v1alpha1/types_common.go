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
// host or pool is lost. It mirrors the compute group's.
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
)

// NotStartedMessage is the message of the Cancelled report a source's poollet
// writes for a withdrawn target endpoint its machine has no migration to: a
// definitive answer that the Machine was not handed over, which it writes
// only once it has seen the endpoint withdrawn, and after which it never
// starts a migration to it.
const NotStartedMessage = "the target endpoint was withdrawn before a migration to it started"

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
