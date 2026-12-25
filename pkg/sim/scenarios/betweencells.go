//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

var betweenCells = scenario("between-cells",
	"A Machine that central manages moves to another cell, live with its VM running all the time, and back offline. The old VM is touched only once the new one has a host, and nothing of it stays behind.",
	func(ctx context.Context, w *world) error {
		here, there := w.cells[0], w.cells[1]
		stops, err := w.watchStops(ctx, w.central)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "vm"); err != nil {
			return err
		}
		m := w.machine("vm", w.cells[:1], withVolume("vm"))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		if err := w.liveNetwork(ctx); err != nil {
			return err
		}
		for _, to := range []struct {
			cell *cell
			mode computev1alpha1.MigrationMode
		}{{there, computev1alpha1.MigrationModeLive}, {here, computev1alpha1.MigrationModeOffline}} {
			old := copyName(m.Name, m.Status.Epoch)
			if err := w.moveTo(ctx, m, to.cell, to.mode); err != nil {
				return err
			}
			host, err := stops.reservedFirst(w, old)
			if err != nil {
				return fmt.Errorf("the Machine moved to %s (%s):\n%w", to.cell.Name(), to.mode, err)
			}
			if host != m.Status.Host {
				return w.unexpected("the Machine runs on the host that was held for it, "+host, errors.New(machineLine(m)), 0)
			}
		}
		return nil
	}, TwoCells, LiveNetwork)
