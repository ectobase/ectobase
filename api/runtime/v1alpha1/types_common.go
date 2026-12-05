// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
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
