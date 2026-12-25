//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"testing"

	"github.com/ectobase/ectobase/pkg/sim"
)

// TestBlocksSince: only a new block of the same backend counts.
func TestBlocksSince(t *testing.T) {
	const mine = "the backend of mine"
	before := []sim.Holdings{{Part: mine, Blocks: []string{"old"}}, {Part: "another"}}
	for name, c := range map[string]struct {
		now  []sim.Holdings
		want bool
	}{
		"none new":             {now: before},
		"none left":            {now: []sim.Holdings{{Part: mine}}},
		"another backend's":    {now: []sim.Holdings{{Part: mine, Blocks: []string{"old"}}, {Part: "another", Blocks: []string{"new"}}}},
		"a new one":            {now: []sim.Holdings{{Part: mine, Blocks: []string{"new", "old"}}}, want: true},
		"nobody answers of it": {},
	} {
		if got := blocksSince(before, c.now, mine); got != c.want {
			t.Errorf("%s: %t", name, got)
		}
	}
}
