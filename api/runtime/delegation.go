// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import "github.com/ectobase/ectobase/api/internal/delegation"

const (
	// DelegatedEpochs is the length of every delegated range, and
	// DelegatedEpochsLow the offset from which one runs low.
	DelegatedEpochs    = delegation.Epochs
	DelegatedEpochsLow = delegation.EpochsLow
	// MaxDelegatedMachineEpoch and MaxDelegatedVolumeEpoch are the highest
	// epochs a range may end at.
	MaxDelegatedMachineEpoch = delegation.MaxMachineEpoch
	MaxDelegatedVolumeEpoch  = delegation.MaxVolumeEpoch
)

// DelegatedRangeEnd is the last epoch of the range delegated after base, or
// an error if it would end above limit (MaxDelegatedMachineEpoch,
// MaxDelegatedVolumeEpoch).
func DelegatedRangeEnd(base, limit int64) (int64, error) { return delegation.RangeEnd(base, limit) }
