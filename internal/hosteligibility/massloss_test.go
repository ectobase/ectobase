// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hosteligibility

import "testing"

func TestMassLoss(t *testing.T) {
	for _, tc := range []struct {
		lost, hosts int
		want        bool
	}{{1, 1, false}, {1, 2, false}, {2, 2, true}, {2, 3, true}, {2, 4, false}, {3, 5, true}, {3, 6, false}} {
		if got := massLoss(tc.lost, tc.hosts); got != tc.want {
			t.Errorf("%d of %d hosts lost: %v", tc.lost, tc.hosts, got)
		}
	}
}
