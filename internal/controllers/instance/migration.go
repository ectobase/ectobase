// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// MigrationTarget returns the epoch of the target the instance controller keeps
// expanded beside m's current one, or 0 (migration spec §3.2, §3.7.3): that of
// an attempt in progress that is not rolling back, as long as the epoch has not
// reached it. It holds a place first, with nothing granted to it (see
// expandTarget). Once the epoch reaches it, the target is the current epoch,
// expanded Active. A rolling-back target is never expanded again; whether
// it is kept is KeptTarget's to say.
func MigrationTarget(m *computev1alpha1.Machine) int64 {
	st := m.Status.Migration
	if !computev1alpha1.MigrationActive(st) || st.TargetEpoch <= m.Status.Epoch || st.Phase == computev1alpha1.MigrationPhaseRollingBack {
		return 0
	}
	return st.TargetEpoch
}

// KeptTarget returns the epoch of the target pruneEpochs keeps for m,
// or 0 (migration spec §3.8): the target MigrationTarget keeps expanded, and the
// target of a Live attempt rolling back after its hand-off while the source's
// outcome for the endpoint it was handed is not known (status.migration
// .handedOff is set). The transfer may have succeeded: the target is then the
// only running copy of the Machine, and the lifecycle controller rolls the
// attempt forward. It clears handedOff once the source reports the migration
// Failed or Cancelled, or shows none, and the target goes. Before the
// hand-off a rollback deletes the target at once.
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

// TargetOfRelease returns the epoch of the target that stays while m's epoch,
// which is released, goes, or 0: an offline move released it to run there next.
// The target only holds its place until then. With an epoch that ends for any
// other reason, or with the Machine, the target goes too.
func TargetOfRelease(m *computev1alpha1.Machine) int64 {
	if !m.DeletionTimestamp.IsZero() || !EpochReleased(m) || m.Status.Release.Reason != computev1alpha1.ReleaseReasonMigration {
		return 0
	}
	return MigrationTarget(m)
}

// StopsToMove reports whether m's current epoch is powered off by an offline
// migration (migration spec §3a.2), which it is once there is a place for the
// next one. The Machine's own spec.power is untouched; a rollback gives the
// epoch its power back.
func StopsToMove(m *computev1alpha1.Machine) bool {
	st := m.Status.Migration
	return computev1alpha1.MigrationActive(st) && st.Phase == computev1alpha1.MigrationPhaseStopping
}
