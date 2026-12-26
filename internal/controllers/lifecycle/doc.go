// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle implements the lifecycle controller. Every Machine is delegated: its
// epoch is an assignment to a cell with a range of epochs, and the cell recovers and moves it
// among its hosts. Central has the rest:
//   - it ends the range of a cell that is Lost, or that an operator gave up on, at the shared
//     backends (a Fence), and that of one that answers by the release of what it holds. Once
//     every backend ended it, Machine.status.epoch advances to the next range (backing off
//     between the recoveries of one Machine), for which a cell is picked anew
//   - it moves a Machine to another cell, asked to by the operator or by a cell without a
//     place for it (migration spec). The next instance gets a place first, and without one
//     the source is not touched. Then live, where the cells hand the guest over and central
//     decides only what they cannot settle; or offline, by stopping the source and releasing
//     its range
//   - a deleted Machine's range ends the same way before the Machine goes
package lifecycle

// FieldManager is the server-side-apply field manager of the lifecycle
// controller. It owns Machine.status.epoch (once initialised),
// status.delegatedUpToEpoch, status.lastRecovery, the Recovery
// condition, a Fence's Complete
// condition and FinalizerRelease. (A ComputeCell's Lost condition is the
// CellReconciler's, internal/controllers/cell.)
const FieldManager = "ectobase-lifecycle"

// MigrationFieldManager is the field manager of the lifecycle controller's
// migration (migration spec §2): it owns Machine.status.migration and the
// Migration condition, and the source instance's spec.migration. A manager
// of its own keeps FieldManager's applies (epoch and Recovery) and these from
// removing each other's fields.
const MigrationFieldManager = "ectobase-lifecycle-migration"

// RescheduleFieldManager owns Machine.status.reschedule.
const RescheduleFieldManager = FieldManager + "-reschedule"

// ReasonSharedHostAddresses is the reason of the Warning event the lifecycle
// controller records on a Machine when the HostLost or CellLost Fence it
// creates leaves out addresses of the lost host that a host which is not lost
// reports too (see SharedHostAddresses). Its note names them.
const ReasonSharedHostAddresses = "SharedHostAddressesNotFenced"

// ReasonForeignHostAddresses is the reason of the Warning event for the
// addresses it leaves out because they are not the cell's own (OwnAddresses).
const ReasonForeignHostAddresses = "ForeignHostAddressesNotFenced"
