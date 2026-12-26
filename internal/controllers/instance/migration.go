// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// MigrationTarget returns the epoch of the instance that holds a place beside m's current
// epoch, or 0 (migration spec §3.2, §3.7.3): that of an attempt in progress that is not
// rolling back, as long as the epoch has not reached it (see expandPlace). Once an attempt
// rolls back its place is never expanded again, and goes (see placeHeld).
func MigrationTarget(m *computev1alpha1.Machine) int64 {
	st := m.Status.Migration
	if !computev1alpha1.MigrationActive(st) || st.TargetEpoch <= m.Status.Epoch || st.Phase == computev1alpha1.MigrationPhaseRollingBack {
		return 0
	}
	return st.TargetEpoch
}

// KeptTarget returns the target epoch of m's attempt while pruneEpochs keeps the range that
// it prepared for the other cell (PreparedEpoch), or 0 (migration spec §3.8): as long as
// MigrationTarget is that epoch, and of a live attempt rolling back after its guest was
// ordered there (status.migration.handedOff), while it is not known whether it left. The
// other cell may be the only one that has the Machine then, and the lifecycle controller
// follows it. It clears handedOff once the guest stayed. Before the order a rollback deletes
// that range at once.
//
// The place itself is not kept for that: the guest is ordered only to an endpoint, which the
// cell reports together with the host of the range's first run, and that run holds its room.
func KeptTarget(m *computev1alpha1.Machine) int64 {
	if target := MigrationTarget(m); target > 0 {
		return target
	}
	st := m.Status.Migration
	if computev1alpha1.MigrationActive(st) && st.HandedOff != "" && st.TargetEpoch > m.Status.Epoch {
		return st.TargetEpoch
	}
	return 0
}

// placeHeld returns the epoch of the instance that holds the next place of the
// delegated Machine m beside its assignment a, or 0. It stays for the assignment
// after a as well, until the first run of that has a host, which is the one that is
// held if it can be: between the two another Machine would take the room.
func placeHeld(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) int64 {
	st := m.Status.Migration
	if target := MigrationTarget(m); target > 0 || !computev1alpha1.MigrationActive(st) || st.Phase != computev1alpha1.MigrationPhaseSwitchingOver {
		return target
	}
	if e := a.Status.Execution; e != nil && e.HostRef != nil {
		return 0
	}
	return st.TargetEpoch
}

// StopsToMove reports whether m's current epoch is powered off by an offline
// migration (migration spec §3a.2), which it is once there is a place for the
// next one. The Machine's own spec.power is untouched; a rollback gives the
// epoch its power back.
func StopsToMove(m *computev1alpha1.Machine) bool {
	st := m.Status.Migration
	return computev1alpha1.MigrationActive(st) && st.Phase == computev1alpha1.MigrationPhaseStopping
}
