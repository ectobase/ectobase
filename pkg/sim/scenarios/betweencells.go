//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"

	"fmt"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

var betweenCells = scenario("between-cells",
	"An operator moves a Machine to another cell, live with its VM never told to stop, and back offline: then the old VM is stopped only once the new one has a host. Nothing of it stays behind.",
	func(ctx context.Context, w *world) error {
		here, there := w.cells[0], w.cells[1]
		stops, err := w.watchStops(ctx, here.api, there.api)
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
		old := w.run(m, 1)
		if err := w.moveTo(ctx, m, there, computev1alpha1.MigrationModeLive); err != nil {
			return err
		}
		if err := stops.power(old); err != nil {
			return w.unexpected("the VM is not stopped for the live move to "+there.Name(), err, 0)
		}
		old = w.run(m, 2)
		if err := w.moveTo(ctx, m, here, computev1alpha1.MigrationModeOffline); err != nil {
			return err
		}
		if err := w.wentThere(ctx, m, here, stops, old); err != nil {
			return fmt.Errorf("the Machine moved to %s offline:\n%w", here.Name(), err)
		}
		return w.fencedNothing(ctx)
	}, TwoCells, LiveNetwork)
