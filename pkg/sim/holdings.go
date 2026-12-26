//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"

	"github.com/ectobase/ectobase/internal/sim/wire"
)

// Holdings is what one part of a provider, its backend or its plugin on a host,
// keeps because of Machines. The APIs do not show it, and no call of ERI asks for
// it: it is for a test that checks that nothing is left.
type Holdings struct {
	// Part names the provider's part, for people.
	Part string
	// Attachments that may use the backend, or that the plugin has on its host.
	Attachments []string
	// Blocks say, one line for each, whom the part keeps cut off now.
	Blocks []string
	// Blocked is how many blocks the part ever made, also those that ended. It
	// shows one that came and went.
	Blocked int
	// HalfPromoted are the attachments that the part began to give the right to write
	// and did not finish with (Provider.HalfPromotes).
	HalfPromoted []string
	// Contested say, one line for each, which volumes clients of more than one
	// attachment can write to now. There must never be one.
	Contested []string
	// Delegations say, one line for each, which cells still have a range of epochs of a
	// Machine's disk or interface: nobody told the backend that it is over, so the cell may
	// take an attachment by it.
	Delegations []string
}

// Holdings asks the simulated parts what they keep. A provider that takes the place
// of one is not among them: see scenarios.Fixture.
func (e *Env) Holdings(ctx context.Context) ([]Holdings, error) {
	answer, err := e.query(ctx, wire.Request{Do: wire.Holdings})
	if err != nil {
		return nil, err
	}
	all := make([]Holdings, 0, len(answer.Holdings))
	for _, h := range answer.Holdings {
		all = append(all, Holdings(h))
	}
	return all, nil
}
