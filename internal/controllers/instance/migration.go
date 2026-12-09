// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// LiveTarget returns the epoch of the live target the instance controller
// keeps expanded for m, or 0 (migration spec §3.2, §3.7.3): the target of a
// Live attempt preparing, migrating or switching over that the epoch has not
// reached yet. Once the epoch reaches it, the target is the current epoch,
// expanded Active. A rolling-back target is never expanded again; whether
// it is kept is KeptTarget's to say.
func LiveTarget(m *computev1alpha1.Machine) int64 {
	st := m.Status.Migration
	if !computev1alpha1.MigrationActive(st) || st.Mode != computev1alpha1.MigrationModeLive || st.TargetEpoch <= m.Status.Epoch {
		return 0
	}
	switch st.Phase {
	case computev1alpha1.MigrationPhasePreparing, computev1alpha1.MigrationPhaseMigrating, computev1alpha1.MigrationPhaseSwitchingOver:
		return st.TargetEpoch
	default:
		return 0
	}
}

// KeptTarget returns the epoch of the live target pruneEpochs keeps for m,
// or 0 (migration spec §3.8): the target LiveTarget keeps expanded, and the
// target of a Live attempt rolling back after its hand-off while the source's
// outcome for the endpoint it was handed is not known (status.migration
// .handedOff is set). The transfer may have succeeded: the target is then the
// only running copy of the Machine, and the lifecycle controller rolls the
// attempt forward. It clears handedOff once the source reports the migration
// Failed or Cancelled, or shows none, and the target goes. Before the
// hand-off a rollback deletes the target at once.
func KeptTarget(m *computev1alpha1.Machine) int64 {
	if target := LiveTarget(m); target > 0 {
		return target
	}
	st := m.Status.Migration
	if computev1alpha1.MigrationActive(st) && st.Mode == computev1alpha1.MigrationModeLive && st.Phase == computev1alpha1.MigrationPhaseRollingBack &&
		st.HandedOff != "" && st.TargetEpoch > m.Status.Epoch {
		return st.TargetEpoch
	}
	return 0
}

// KeepsOlderEpochs reports whether m's epochs below its current one are kept
// rather than pruned (migration spec §3.7.6, §3a.5): while a live attempt is
// in progress, its source stays until the Machine runs at the target; an
// offline attempt keeps its source only until the advance. After it, the
// Fence has cut the source off and no rollback follows, so nothing needs
// it; kept bound, it would keep the new epoch off its host, the only one
// that may have room, with nothing to time the attempt out. Pruned, it frees
// that host once released, so at worst the Machine comes back on it.
// Recovery keeps nothing: without an attempt in progress, older epochs go at
// once.
func KeepsOlderEpochs(m *computev1alpha1.Machine) bool {
	st := m.Status.Migration
	if !computev1alpha1.MigrationActive(st) {
		return false
	}
	return st.Mode != computev1alpha1.MigrationModeOffline || st.TargetEpoch > m.Status.Epoch
}

// OfflinePowerOff reports whether m's current epoch is powered off by an
// offline migration (migration spec §3a.2): an Offline attempt in progress
// that has not advanced and is not rolling back. The Machine's own
// spec.power is untouched; a rollback gives the epoch its power back.
func OfflinePowerOff(m *computev1alpha1.Machine) bool {
	st := m.Status.Migration
	return computev1alpha1.MigrationActive(st) && st.Mode == computev1alpha1.MigrationModeOffline &&
		st.Phase != computev1alpha1.MigrationPhaseRollingBack && st.TargetEpoch > m.Status.Epoch
}
