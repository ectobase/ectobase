// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle implements the lifecycle controller (recovery spec §3–§5):
//   - the pool reconciler declares a MachinePool Lost once its broker's Lease
//     stayed expired longer than the pool grace period, after a Frozen window
//   - the Machine reconciler recovers a Machine whose current epoch has a
//     trigger: it fences the epoch at the shared backends (a Fence), waits for
//     the Fence to be Complete, advances Machine.status.epoch (backing off
//     between the advances of one Machine), and releases the broker's hold on
//     the fenced epoch's grants, before a deleted Machine goes too
package lifecycle

// FieldManager is the server-side-apply field manager of the lifecycle
// controller. It owns Machine.status.epoch (once initialised), the Recovery
// condition and the Machine's FinalizerRelease, a Fence's Complete
// condition and FinalizerRelease, and a MachinePool's Lost condition.
const FieldManager = "ectobase-lifecycle"
