// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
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
