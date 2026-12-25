// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/api/compute"
)

const (
	// ConditionMigration reports, on a Machine, the lifecycle controller's
	// migration of it (migration spec §2).
	ConditionMigration = "Migration"
	// ReasonPreparing: a live target is being expanded, placed, granted and
	// prepared.
	ReasonPreparing = "Preparing"
	// ReasonMigrating: the source transfers the machine to the target.
	ReasonMigrating = "Migrating"
	// ReasonSwitchingOver: the Machine moves to the target epoch.
	ReasonSwitchingOver = "SwitchingOver"
	// ReasonRollingBack: a live attempt releases its target.
	ReasonRollingBack = "RollingBack"
	// ReasonStopping: an offline attempt stops the source, and then waits until
	// its host let go of it. In Recovery, the Machine is being deleted, and its
	// guest is to stop before its epoch ends.
	ReasonStopping = "Stopping"
	// ReasonSucceeded (True): the Machine runs at the epoch it migrated to.
	ReasonSucceeded = "Succeeded"
	// ReasonRolledBack: the attempt ended without moving the Machine; the
	// message carries the cause.
	ReasonRolledBack = "RolledBack"
	// ReasonBlocked: the Machine is asked to migrate but cannot; the message
	// names the level that refuses.
	ReasonBlocked = "Blocked"
	// ReasonQueued: the Machine waits, and goes on by itself: for its draining host's
	// migration concurrency, or to move live, until its cell is Connected and Trusted.
	ReasonQueued = "Queued"

	// AnnotationMigrate on a Machine asks the lifecycle controller to
	// migrate it away from the epoch its value names, a positive integer
	// without leading zeros. It is ignored once status.epoch is past that
	// epoch; removing it before the switchover cancels the migration. The
	// apiserver rejects a malformed value, and an invalid hint or mode.
	AnnotationMigrate = compute.AnnotationMigrate
	// AnnotationMigrateCell optionally names the ComputeCell to migrate to:
	// a DNS-1123 label.
	AnnotationMigrateCell = compute.AnnotationMigrateCell
	// AnnotationMigrateHost optionally names the Host to migrate to: a
	// DNS-1123 label.
	AnnotationMigrateHost = compute.AnnotationMigrateHost
	// AnnotationMigrateMode is Live, Offline or Auto (the default).
	AnnotationMigrateMode = compute.AnnotationMigrateMode
)

// MigrationActive reports whether st is an attempt in progress: its phase is
// set.
func MigrationActive(st *MachineMigrationStatus) bool {
	return st != nil && st.Phase != ""
}

// InvalidAnnotations returns what the apiserver's validation finds wrong
// with the lifecycle annotations among annotations (migrate, migrate-mode,
// migrate-host, migrate-cell and recover), or nil. The apiserver rejects a
// Machine carrying them; a controller that meets one anyway treats it as a
// refusal, never as no request.
func InvalidAnnotations(annotations map[string]string) error {
	return compute.ValidateMachineAnnotations(annotations, field.NewPath("metadata", "annotations")).ToAggregate()
}
