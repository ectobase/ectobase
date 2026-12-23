// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle implements the lifecycle controller (recovery spec §3–§5):
//   - the Machine reconciler recovers a Machine whose current epoch has a
//     trigger: it fences the epoch at the shared backends (a Fence), waits for
//     the Fence to be Complete, advances Machine.status.epoch (backing off
//     between the advances of one Machine), and releases the broker's hold on
//     the fenced epoch's grants, before a deleted Machine goes too
//   - the same Machine reconciler migrates a Machine asked to (migration
//     spec): live, with a target instance, a hand-off of its endpoint and an
//     epoch advance as the commit point, rolled back while that is not
//     reached; or offline, by stopping and fencing the source, then
//     advancing
package lifecycle

// FieldManager is the server-side-apply field manager of the lifecycle
// controller. It owns Machine.status.epoch (once initialised), the Recovery
// condition and the Machine's FinalizerRelease, a Fence's Complete
// condition and FinalizerRelease. (A ComputeCell's Lost condition is the
// CellReconciler's, internal/controllers/cell.)
const FieldManager = "ectobase-lifecycle"

// MigrationFieldManager is the field manager of the lifecycle controller's
// migration (migration spec §2): it owns Machine.status.migration and the
// Migration condition, and the source instance's spec.migration. A manager
// of its own keeps FieldManager's applies (epoch and Recovery) and these from
// removing each other's fields.
const MigrationFieldManager = "ectobase-lifecycle-migration"

// ReasonSharedHostAddresses is the reason of the Warning event the lifecycle
// controller records on a Machine when the HostLost or CellLost Fence it
// creates leaves out addresses of the lost host that a host which is not lost
// reports too (see SharedHostAddresses). Its note names them.
const ReasonSharedHostAddresses = "SharedHostAddressesNotFenced"

// ReasonForeignHostAddresses is the reason of the Warning event for the
// addresses it leaves out because they are not the cell's own (OwnAddresses).
const ReasonForeignHostAddresses = "ForeignHostAddressesNotFenced"
