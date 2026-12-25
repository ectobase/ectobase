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
	"github.com/ectobase/ectobase/pkg/sim"
)

var noRoom = scenario("no-room",
	"A host is drained, and one of its VMs fits on no other host. It runs on untouched and its Machine says why, while the drain goes on with the others. An operator who asks for the move gets the same answer. Once there is room, the VM moves.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		c := w.cells[0]
		half, err := w.more(ctx, c, false)
		if err != nil {
			return err
		}
		big, err := w.class(ctx, "big", half)
		if err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, w.central)
		if err != nil {
			return err
		}
		// A big one on each host, as two do not fit on one, and a small one beside one of them.
		on := map[string][]*computev1alpha1.Machine{}
		var from *sim.Host
		for i := range len(c.Hosts()) + 1 {
			name := fmt.Sprintf("vm-%d", i)
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			options := []func(*computev1alpha1.Machine){withVolume(name)}
			if i < len(c.Hosts()) {
				options = append(options, ofClass(big))
			}
			m := w.machine(name, w.cells[:1], options...)
			if err := w.create(ctx, m); err != nil {
				return err
			}
			if err := w.refusesLive(ctx, m); err != nil {
				return err
			}
			_, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			if on[h.Name()] = append(on[h.Name()], m); len(on[h.Name()]) > 1 {
				from = h
			}
		}
		if len(on) != len(c.Hosts()) || from == nil {
			return w.unexpected("one Machine on each host, and two on one of them", fmt.Errorf("they are on %d of %d hosts", len(on), len(c.Hosts())), 0, w.in(c, "get machineinstances -o wide"))
		}
		stuck, small := on[from.Name()][0], on[from.Name()][1]

		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		if err := w.staysPut(ctx, stuck, 0, stops); err != nil {
			return fmt.Errorf("the host %s is drained, and no other has room for %s:\n%w", from.Name(), stuck.Name, err)
		}
		refused, err := w.refusedLive(ctx)
		if err != nil {
			return err
		}
		if err := w.moved(ctx, small, 2, computev1alpha1.MigrationModeOffline, refused); err != nil {
			return fmt.Errorf("the drain of %s goes on with the next Machine:\n%w", from.Name(), err)
		}

		if err := w.undrain(ctx, c, from); err != nil {
			return err
		}
		if err := w.central.Get(ctx, w.key(stuck.Name), stuck); err != nil {
			return err
		}
		last := stuck.Status.Migration.LastAttemptEpoch
		if err := w.migrate(ctx, stuck, computev1alpha1.MigrationModeOffline); err != nil {
			return err
		}
		if err := w.staysPut(ctx, stuck, last, stops); err != nil {
			return fmt.Errorf("an operator asks for a move of %s, and no other host has room:\n%w", stuck.Name, err)
		}

		// The big ones of the other hosts go: now there is room.
		for host, machines := range on {
			if host != from.Name() {
				if err := w.remove(ctx, machines...); err != nil {
					return err
				}
			}
		}
		return w.await(ctx, "the Machine "+stuck.Name+" runs on another host than "+from.Name(), func() error {
			if err := w.central.Get(ctx, w.key(stuck.Name), stuck); err != nil {
				return err
			}
			if s := stuck.Status; s.State != computev1alpha1.MachineStateRunning || s.Epoch < 2 || s.Host == "" || s.Host == from.Name() {
				return errors.New(machineLine(stuck))
			}
			return nil
		}, w.inCentral("get machine "+stuck.Name+" -o yaml"))
	}, TwoHosts)

// staysPut waits until a move of m was given up for lack of a place, one that started
// after the attempt last (0 for any), and checks that m's VM never noticed, and that nothing holds a place for m any
// more.
func (w *world) staysPut(ctx context.Context, m *computev1alpha1.Machine, last int64, stops *stops) error {
	epoch, host, gaveUp := m.Status.Epoch, m.Status.Host, int64(0)
	if err := w.await(ctx, fmt.Sprintf("the Machine %s says that there is no place for it (Migration is RolledBack), and its VM runs on", m.Name), func() error {
		if err := stops.of(copyName(m.Name, epoch)); err != nil {
			return err
		}
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		c, st := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration), m.Status.Migration
		if c == nil || st == nil || st.LastAttemptEpoch <= last || c.Reason != computev1alpha1.ReasonRolledBack || !strings.Contains(c.Message, "no place") {
			return errors.New(condition(m.Status.Conditions, computev1alpha1.ConditionMigration))
		}
		gaveUp = st.LastAttemptEpoch
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"), w.inCentral("get machineinstances -o yaml")); err != nil {
		return err
	}
	if err := w.runs(ctx, m, epoch); err != nil {
		return err
	}
	if m.Status.Host != host {
		return w.unexpected("the Machine "+m.Name+" is still on "+host, errors.New(machineLine(m)), 0)
	}
	if err := w.nothingOf(ctx, copyName(m.Name, gaveUp), w.cells...); err != nil {
		return err
	}
	return stops.of(copyName(m.Name, epoch))
}
