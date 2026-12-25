//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

var lastPlace = scenario("last-place",
	"All hosts of a cell are drained at once, and there is room for one of their VMs only, in another cell. One moves there. The others run on untouched, and their Machines say why. An operator who asks for a move without a place gets the same answer.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		from, to := w.cells[0], w.cells[1]
		stops, err := w.watchStops(ctx, from.api, to.api)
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
			if big[c], err = w.class(ctx, "big-"+c.Name(), half); err != nil {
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
			if err := w.staysPut(ctx, m, stops); err != nil {
				return fmt.Errorf("%s took the last place:\n%w", moved.Name, err)
			}
		}
		// The other cell is full now, too.
		full := all[to][1]
		if err := w.migrate(ctx, full, computev1alpha1.MigrationModeOffline); err != nil {
			return err
		}
		if err := w.staysPut(ctx, full, stops); err != nil {
			return fmt.Errorf("an operator asked for a move of %s, and %s is full:\n%w", full.Name, to.Name(), err)
		}
		return nil
	}, TwoHosts, TwoCells)

// staysPut waits until a move of m was given up for lack of a place, and checks that m's VM,
// its first, never noticed, and that nothing holds a place for m any more.
func (w *world) staysPut(ctx context.Context, m *computev1alpha1.Machine, stops *stops) error {
	vm, host, gaveUp := w.run(m, 1), m.Status.Host, int64(0)
	if err := w.await(ctx, fmt.Sprintf("the Machine %s says that there is no place for it (Migration is RolledBack), and its VM runs on", m.Name), func() error {
		if err := stops.of(vm); err != nil {
			return err
		}
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		c, st := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration), m.Status.Migration
		if c == nil || st == nil || c.Reason != computev1alpha1.ReasonRolledBack || !strings.Contains(c.Message, "no place") {
			return errors.New(condition(m.Status.Conditions, computev1alpha1.ConditionMigration))
		}
		gaveUp = st.LastAttemptEpoch
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"), w.inCentral("get machineinstances -o yaml")); err != nil {
		return err
	}
	if err := w.runsAt(ctx, m, 1); err != nil {
		return err
	}
	if m.Status.Host != host {
		return w.unexpected("the Machine "+m.Name+" is still on "+host, errors.New(machineLine(m)), 0)
	}
	if err := w.nothingOf(ctx, copyName(m.Name, gaveUp), w.cells...); err != nil {
		return err
	}
	return stops.of(vm)
}
