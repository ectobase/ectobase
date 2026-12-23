// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package delegation holds the epoch arithmetic of a delegated range, which
// the compute and the runtime API validate alike.
package delegation

import (
	"fmt"
	"math"
)

const (
	// Epochs is the length of every delegated range: after the epoch base
	// of an assignment, its executions use base+1 to base+Epochs. It is one
	// number for a Machine and each of its volumes, so that one offset
	// counts in all of them.
	Epochs = 1000
	// EpochsLow is the offset from which a range runs low.
	EpochsLow = 900

	// MaxMachineEpoch is the highest epoch of a delegated Machine, and so
	// of its network subjects: a network backend carries it in 32 bits (the
	// EVPN MAC mobility sequence).
	MaxMachineEpoch = math.MaxUint32
	// MaxVolumeEpoch is the highest epoch of a delegated Volume.
	MaxVolumeEpoch = math.MaxInt64
)

// RangeEnd is the last epoch of the range after base, or an error if base is
// no epoch or the range would end above limit. A range is never cut short,
// and never wraps.
func RangeEnd(base, limit int64) (int64, error) {
	switch {
	case base < 1:
		return 0, fmt.Errorf("epoch %d has no range: epochs start at 1", base)
	case base > limit-Epochs:
		return 0, fmt.Errorf("the %d epochs after epoch %d end above %d, the highest epoch", Epochs, base, limit)
	}
	return base + Epochs, nil
}
