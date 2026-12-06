// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle implements the lifecycle controller (recovery spec §3–§5):
//   - the pool reconciler declares a MachinePool Lost once its broker's Lease
//     stayed expired longer than the pool grace period, after a Frozen window
//   - the Machine reconciler recovers a Machine whose current epoch has a
//     trigger: it fences the epoch at the shared backends (a Fence), waits for
//     the Fence to be Complete, advances Machine.status.epoch, and releases
//     the broker's hold on the fenced epoch's grants
package lifecycle
