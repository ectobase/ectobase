//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

var cellFull = scenario("cell-full",
	"A host is drained, and its cell has no other place for a VM that the cell may move by itself. The cell asks central, which holds the last place of another cell for it. Only then is the VM stopped, and it starts in that place, which nobody else got meanwhile. Nothing is fenced, and nothing of it stays behind.",
	func(ctx context.Context, w *world) error {
		here, there := w.cells[0], w.cells[1]
		half, err := w.more(ctx, here, false)
		if err != nil {
			return err
		}
		big, err := w.delegated(ctx, "big", half)
		if err != nil {
			return err
		}
		// A Machine on each host but one of the other cell. No host has room for two.
		if err := w.volume(ctx, "vm"); err != nil {
			return err
		}
		vm := w.machine("vm", []*cell{here}, withVolume("vm"), ofClass(big))
		if err := w.create(ctx, vm); err != nil {
			return err
		}
		var last *computev1alpha1.Machine
		for _, c := range w.cells {
			for i := range len(c.Hosts()) - 1 {
				last = w.machine(fmt.Sprintf("%s-%d", c.Name(), i), []*cell{c}, ofClass(big))
				if err := w.create(ctx, last); err != nil {
					return err
				}
			}
		}
		if err := w.allow(ctx, vm, w.cells...); err != nil {
			return err
		}
		if err := w.central.Get(ctx, w.key(vm.Name), vm); err != nil {
			return err
		}
		_, from, err := w.cellOf(ctx, vm)
		if err != nil {
			return err
		}
		old, err := w.execution(ctx, here, vm)
		if err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, here.api, there.api)
		if err != nil {
			return err
		}
		assignment, held, next := copyName(vm.Name, vm.Status.Epoch), copyName(vm.Name, vm.Status.DelegatedUpToEpoch+1), vm.Status.DelegatedUpToEpoch+2

		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, here, from, false) })
		if err := w.setDrain(ctx, here, from, true); err != nil {
			return err
		}
		// From now on nobody else gets the place, neither while the VM stops nor when it
		// changes from one epoch to the next.
		if err := w.await(ctx, "a host of "+there.Name()+" holds a place for the Machine vm", func() error {
			if err := stops.of(old.Name); err != nil {
				return err
			}
			i := &runtimev1alpha1.MachineInstance{}
			if err := there.api.Get(ctx, w.key(held), i); err != nil {
				return err
			}
			if i.Spec.HostRef == nil || i.Spec.Reservation == nil {
				return errors.New(line(i))
			}
			return nil
		}, w.in(here, "get machineinstance "+assignment+" -o yaml"), w.inCentral("get machine vm -o yaml"), w.inCentral("get machineinstances -o yaml")); err != nil {
			return fmt.Errorf("the host %s is drained, and %s has no other place:\n%w", from.Name(), here.Name(), err)
		}
		rival := w.machine("rival", []*cell{there}, ofClass(big))
		if err := w.central.Create(ctx, rival); err != nil {
			return err
		}
		if err := w.moved(ctx, vm, next, computev1alpha1.MigrationModeOffline, "live refused: the Machine is delegated"); err != nil {
			return err
		}
		if err := w.wentThere(ctx, vm, there, stops, old.Name); err != nil {
			return err
		}
		if err := w.unplaced(ctx, rival); err != nil {
			return fmt.Errorf("the last place of %s was held for vm:\n%w", there.Name(), err)
		}
		for _, name := range []string{assignment, old.Name, held} {
			if err := w.nothingOf(ctx, name, w.cells...); err != nil {
				return err
			}
		}
		if err := w.drained(ctx, here, from); err != nil {
			return err
		}
		if err := w.hostEmpty(ctx, here, from.Name()); err != nil {
			return w.unexpected("nothing is on the drained host "+from.Name(), err, 0, w.in(here, "get host,hostallocation "+from.Name()+" -o yaml"))
		}
		fences := &runtimev1alpha1.FenceList{}
		if err := w.central.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
			return err
		}
		if len(fences.Items) > 0 {
			return w.unexpected("nothing is fenced", errors.New(line(&fences.Items[0])), 0, w.inCentral("get fences -o yaml"))
		}
		// The place is counted once: with one more free, there is exactly one.
		if err := w.remove(ctx, last); err != nil {
			return err
		}
		if err := w.runs(ctx, rival, 1); err != nil {
			return fmt.Errorf("a Machine made room in %s:\n%w", there.Name(), err)
		}
		return nil
	}, TwoCells, TwoHosts)

// wentThere checks that m runs in c on the host that was held for it, and that its old VM
// was stopped only once that was.
func (w *world) wentThere(ctx context.Context, m *computev1alpha1.Machine, c *cell, stops *stops, old string) error {
	in, on, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	host, err := stops.reservedFirst(w, old)
	if err != nil {
		return err
	}
	if in.Name() != c.Name() || on.Name() != host {
		return w.unexpected(fmt.Sprintf("the Machine %s runs in %s on the host that was held for it, %s", m.Name, c.Name(), host), errors.New(machineLine(m)), 0,
			w.inCentral("get machineinstances -o yaml"))
	}
	return nil
}
