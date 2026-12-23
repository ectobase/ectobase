//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package simtest is pkg/sim for Go tests.
//
// It is experimental: it may change with any version.
package simtest

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
)

const logLines = 100

// Start starts an environment for t and stops it when t and its cleanups are
// done: a cleanup that the test registers later still reaches it. If the
// start fails, so does t. A failed test logs the end of the environment's
// log.
//
// Tests that share an environment call sim.Start in their TestMain instead.
func Start(t testing.TB, o sim.Options) *sim.Env {
	t.Helper()
	// Not t.Context(): it ends before the cleanups run.
	env, err := sim.Start(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			if b, err := os.ReadFile(filepath.Join(env.Dir(), wire.LogFile)); err == nil {
				t.Logf("the end of the simulator's log:\n%s", wire.Tail(b, logLines))
			}
		}
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	return env
}
