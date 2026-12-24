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

var lastPlace = scenario("last-place",
	"All hosts of a cell are drained at once, and there is room for one of their VMs only, in another cell. One moves there. The others run on untouched, and their Machines say why.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		from, to := w.cells[0], w.cells[1]
		stops, err := w.watchStops(ctx, w.central)
		if err != nil {
			return err
		}
		big := map[*cell]string{}
		all := map[*cell][]*computev1alpha1.Machine{}
		for i, c := range w.cells[:2] {
			half, err := w.more(ctx, c, false)
			if err != nil {
				return err
			}
			if big[c], err = w.class(ctx, "big-"+c.Name(), half, ""); err != nil {
				return err
			}
			for j := range c.Hosts() {
				name := fmt.Sprintf("vm-%d-%d", i, j)
				if err := w.volume(ctx, name); err != nil {
					return err
				}
				m := w.machine(name, []*cell{c}, withVolume(name), ofClass(big[c]))
				if err := w.create(ctx, m); err != nil {
					return err
				}
				if err := w.refusesLive(ctx, m); err != nil {
					return err
				}
				all[c] = append(all[c], m)
			}
		}
		if err := w.remove(ctx, all[to][0]); err != nil {
			return err
		}
		for _, m := range all[from] {
			if err := w.allow(ctx, m, from, to); err != nil {
				return err
			}
		}
		for _, h := range from.Hosts() {
			w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, from, h, false) })
			if err := w.setDrain(ctx, from, h, true); err != nil {
				return err
			}
		}

		var moved *computev1alpha1.Machine
		if err := w.await(ctx, "one of the Machines runs in "+to.Name(), func() error {
			var seen []error
			for _, m := range all[from] {
				if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
					return err
				}
				// The Machine still shows the state of its last VM until the next one exists.
				if m.Status.State == computev1alpha1.MachineStateRunning && m.Status.Epoch > 1 {
					_, _, err := w.cellOf(ctx, m)
					if err == nil {
						moved = m
						return nil
					}
					seen = append(seen, err)
				}
				seen = append(seen, errors.New(machineLine(m)))
			}
			return errors.Join(seen...)
		}, w.inCentral("get machines,machineinstances -o yaml")); err != nil {
			return err
		}
		if c, _, err := w.cellOf(ctx, moved); err != nil {
			return err
		} else if c != to {
			return w.unexpected("the Machine "+moved.Name+" moved to "+to.Name()+", which has the only place", errors.New("it is in "+c.Name()), 0, w.inCentral("get machineinstances -o yaml"))
		}
		for _, m := range all[from] {
			if m == moved {
				continue
			}
			if err := w.staysPut(ctx, m, 0, stops); err != nil {
				return fmt.Errorf("%s took the last place:\n%w", moved.Name, err)
			}
		}
		return nil
	}, TwoHosts, TwoCells)
