// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle implements the lifecycle controller (recovery spec §3–§5):
//   - the Machine reconciler recovers a Machine whose current epoch has a
//     trigger. An epoch whose host cannot be asked, as it is lost or the
//     operator gave up on it, is fenced at the shared backends (a Fence), and is
//     over once the Fence is Complete; the broker's hold on its grants is then
//     released. Any other is released (Machine.status.release): the instance
//     controller deletes what it had, and it is over once its hosts let go of
//     that. Then Machine.status.epoch advances (backing off between the
//     recoveries of one Machine)
//   - a deleted Machine's last epoch ends the same way before the Machine goes
//   - the same Machine reconciler migrates a Machine asked to (migration
//     spec). Its next instance gets a place first, and without one its source is
//     not touched. Then live, by a hand-off of the target's endpoint and an
//     epoch advance as the commit point, rolled back while that is not
//     reached; or offline, by stopping the source and releasing its epoch
package lifecycle

// FieldManager is the server-side-apply field manager of the lifecycle
// controller. It owns Machine.status.epoch (once initialised),
// status.release, status.lastRecovery, the Recovery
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

// GenerationFieldManager is the field manager of central's orders to end the
// generation of a lost host (LabelEndHostGeneration on an instance), of its own so
// that an apply without the label takes the order back.
const GenerationFieldManager = "ectobase-lifecycle-generation"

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
