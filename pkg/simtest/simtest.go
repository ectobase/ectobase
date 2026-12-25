//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package simtest is pkg/sim for Go tests.
//
// It is experimental: it may change with any version.
package simtest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
	"github.com/ectobase/ectobase/pkg/sim/scenarios"
)

const logLines = 100

// Start starts an environment for t and stops it when t and its cleanups are
// done: a cleanup that the test registers later still reaches it. If the
// start fails, so does t. A failed test logs the end of the environment's
// log, and where all of it is kept: in a new directory in $ECTOBASE_SIM_LOGS, or
// where the system has its temporary files.
//
// Tests that share an environment call sim.Start in their TestMain instead.
func Start(t testing.TB, o sim.Options) *sim.Env {
	t.Helper()
	// Not t.Context(): it ends before the cleanups run.
	env, err := sim.Start(context.Background(), o)
	if errors.Is(err, sim.ErrStart) {
		t.Fatalf("INCONCLUSIVE: nothing was tested: %v", err)
	}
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
	logs.KeepOfFailed(t, env.Dir())
	return env
}

// Run runs the scenarios that o selects in env, each as a subtest of its
// name. One that is UNSUPPORTED or SKIPPED is a skipped subtest that says
// why; the test fails if o makes it mandatory. One that is INCONCLUSIVE fails and
// says so: it counts as not run, and a skipped test would pass for green. At the end it logs how many
// scenarios ended in which way: go test -v shows it.
//
// A failure says what the Kubernetes APIs showed at that moment, and which
// commands and files show more. They need the environment: to look into it
// afterwards, run the test against one of sim.Attach.
func Run(t *testing.T, env *sim.Env, o scenarios.Options) {
	t.Helper()
	selected, err := o.Selected()
	if err != nil {
		t.Fatal(err)
	}
	var results []scenarios.Result
	for _, s := range selected {
		t.Run(s.Name, func(t *testing.T) {
			r := s.Check(t.Context(), env, o.Fixture)
			results = append(results, r)
			for _, step := range r.LeftOut {
				t.Logf("left out: %s", step)
			}
			for _, n := range r.Notes {
				t.Log(n)
			}
			for _, block := range r.Blocks {
				t.Logf("still blocked: %s", block)
			}
			if r.Kept != "" {
				t.Logf("its log and objects are kept in %s", r.Kept)
			}
			switch r.Outcome {
			case scenarios.Fail:
				t.Errorf("%s\n%s", s.About, r.Reason)
			case scenarios.Inconclusive:
				t.Errorf("%s: %s", r.Outcome, r.Reason)
			case scenarios.Unsupported, scenarios.Skipped:
				t.Skipf("%s: %s", r.Outcome, r.Reason)
			}
		})
	}
	report := scenarios.NewReport(o, results)
	t.Log(report.Summary())
	for _, m := range report.Missing {
		t.Error(m)
	}
}
