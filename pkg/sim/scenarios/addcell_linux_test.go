// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/pkg/sim"
)

// TestAddCell: a cell that is added while Machines run needs no change and no restart of a
// provider. It recovers a Machine by itself, and the Machine of another cell runs on. It is
// no Scenario, as it does not leave the environment as it was.
func TestAddCell(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "ectobase-sim")
	if out, err := exec.Command("go", "build", "-o", binary, "github.com/ectobase/ectobase/cmd/ectobase-sim").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	log.SetLogger(logr.Discard())
	env, err := sim.Start(t.Context(), sim.Options{Binary: binary})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	logs.KeepOfFailed(t, env.Dir())
	r := withLoss("add-cell", "", func(ctx context.Context, w *world) error {
		steady, _, err := w.byItself(ctx, "steady", w.cells[0])
		if err != nil {
			return err
		}
		x, err := w.execution(ctx, w.cells[0], steady)
		if err != nil {
			return err
		}
		runsOn, err := w.watchRunning(ctx, w.cells[0], x.Name)
		if err != nil {
			return err
		}
		added, err := env.AddCell(ctx)
		if err != nil {
			return err
		}
		api, err := client.NewWithWatch(added.Config(), client.Options{Scheme: w.central.Scheme()})
		if err != nil {
			return err
		}
		c := &cell{added, api}
		w.cells = append(w.cells, c)
		m, _, err := w.byItself(ctx, "new", c)
		if err != nil {
			return err
		}
		if _, err := w.recoversByItself(ctx, m, c); err != nil {
			return err
		}
		return runsOn()
	}, TwoHosts, Delegation).Check(t.Context(), env, Fixture{})
	if r.Outcome != Pass {
		t.Fatalf("%s: %s", r.Outcome, r.Reason)
	}
}
