// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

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
	// ReasonStopping: an offline attempt stops and fences the source.
	ReasonStopping = "Stopping"
	// ReasonSucceeded (True): the Machine runs at the epoch it migrated to.
	ReasonSucceeded = "Succeeded"
	// ReasonRolledBack: the attempt ended without moving the Machine; the
	// message carries the cause.
	ReasonRolledBack = "RolledBack"
	// ReasonBlocked: the Machine is asked to migrate but cannot; the message
	// names the level that refuses.
	ReasonBlocked = "Blocked"
	// ReasonQueued: the Machine waits for its draining host's migration
	// concurrency.
	ReasonQueued = "Queued"

	// AnnotationMigrate on a Machine asks the lifecycle controller to
	// migrate it away from the epoch its value names. It is ignored once
	// status.epoch is past that epoch; removing it before the switchover
	// cancels the migration.
	AnnotationMigrate = "compute.ectobase.dev/migrate"
	// AnnotationMigratePool optionally names the MachinePool to migrate to.
	AnnotationMigratePool = "compute.ectobase.dev/migrate-pool"
	// AnnotationMigrateHost optionally names the Host to migrate to.
	AnnotationMigrateHost = "compute.ectobase.dev/migrate-host"
	// AnnotationMigrateMode is Live, Offline or Auto (the default).
	AnnotationMigrateMode = "compute.ectobase.dev/migrate-mode"
)

// MigrationActive reports whether st is an attempt in progress: its phase is
// set.
func MigrationActive(st *MachineMigrationStatus) bool {
	return st != nil && st.Phase != ""
}
