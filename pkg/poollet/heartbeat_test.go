// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"testing"
	"time"
)

func TestLeaseSeconds(t *testing.T) {
	tests := []struct {
		d    time.Duration
		want int32
	}{
		{40 * time.Second, 40},
		{1500 * time.Millisecond, 2},
		{time.Second + time.Nanosecond, 2},
		{time.Second, 1},
		{time.Millisecond, 1},
		{0, 1},
	}
	for _, tt := range tests {
		if got := leaseSeconds(tt.d); got != tt.want {
			t.Errorf("leaseSeconds(%v) = %d, want %d", tt.d, got, tt.want)
		}
	}
}
