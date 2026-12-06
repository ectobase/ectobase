// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

// Role is the role a MachineInstance plays for its Machine.
type Role string

const (
	RoleActive          Role = "Active"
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
	Name string
	UID  types.UID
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
// host or pool is lost. It mirrors the compute group's.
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

// InstanceClass is the machine class an instance was resolved with.
type InstanceClass struct {
	Name      string
	Resources corev1.ResourceList
	// Recovery is the class's recovery, copied with its resources; nil means
	// FenceAndRecover.
	Recovery *InstanceRecovery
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
)
