// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"testing"
)

// TestSupervise: a process that nothing stopped has failed, whatever it says.
func TestSupervise(t *testing.T) {
	broken := errors.New("broken")
	untilStopped := func(err error) func(context.Context) error {
		return func(ctx context.Context) error { <-ctx.Done(); return err }
	}
	for name, c := range map[string]struct {
		start func(context.Context) error
		end   func(*Process)
		want  string
	}{
		"by itself, without an error": {start: func(context.Context) error { return nil }, want: "it ended by itself, without an error"},
		"by itself, with an error":    {start: func(context.Context) error { return broken }, want: "it ended by itself: broken"},
		"stopped":                     {start: untilStopped(nil), end: (*Process).Stop},
		"stopped, with an error":      {start: untilStopped(broken), end: (*Process).Stop, want: "broken"},
		"killed":                      {start: untilStopped(broken), end: (*Process).Kill},
		"stopped after its end":       {start: func(context.Context) error { return nil }, end: func(p *Process) { <-p.Exited(); p.Stop() }, want: "it ended by itself, without an error"},
	} {
		t.Run(name, func(t *testing.T) {
			p := newProcess("")
			p.run(c.start)
			if c.end != nil {
				c.end(p)
			}
			got := ""
			if err := p.Supervise(); err != nil {
				got = err.Error()
			}
			if got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}
