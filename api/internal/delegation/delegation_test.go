// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"math"
	"testing"
)

func TestRangeEnd(t *testing.T) {
	for _, tt := range []struct {
		base, limit, want int64
	}{
		{1, MaxMachineEpoch, 1001},
		{MaxMachineEpoch - Epochs, MaxMachineEpoch, MaxMachineEpoch},
		{MaxMachineEpoch - Epochs + 1, MaxMachineEpoch, 0},
		{MaxMachineEpoch, MaxVolumeEpoch, MaxMachineEpoch + Epochs},
		{math.MaxInt64 - Epochs, MaxVolumeEpoch, math.MaxInt64},
		{math.MaxInt64 - Epochs + 1, MaxVolumeEpoch, 0},
		{math.MaxInt64, MaxVolumeEpoch, 0},
		{0, MaxVolumeEpoch, 0},
		{math.MinInt64, MaxVolumeEpoch, 0},
	} {
		got, err := RangeEnd(tt.base, tt.limit)
		if got != tt.want || (err == nil) != (tt.want != 0) {
			t.Errorf("RangeEnd(%d, %d) = %d, %v, want %d", tt.base, tt.limit, got, err, tt.want)
		}
	}
}
