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
// expanded Active. A rolling-back target is deleted.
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

// OfflinePowerOff reports whether m's current epoch is powered off by an
// offline migration (migration spec §3a.2): an Offline attempt in progress
// that has not advanced and is not rolling back. The Machine's own
// spec.power is untouched; a rollback gives the epoch its power back.
func OfflinePowerOff(m *computev1alpha1.Machine) bool {
	st := m.Status.Migration
	return computev1alpha1.MigrationActive(st) && st.Mode == computev1alpha1.MigrationModeOffline &&
		st.Phase != computev1alpha1.MigrationPhaseRollingBack && st.TargetEpoch > m.Status.Epoch
}
