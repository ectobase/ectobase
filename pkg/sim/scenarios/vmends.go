//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var vmEnds = scenario("vm-ends",
	"A VM's process dies on a host that works: the Machine starts again there with its volume and its network, once the host let go of the old epoch; nobody is fenced, and no other Machine is touched.",
	func(ctx context.Context, w *world) error {
		// One for each host: with all of them there, the one that ends has no
		// other place than its own.
		c := w.cells[0]
		half, err := w.more(ctx, c, false)
		if err != nil {
			return err
		}
		big, err := w.class(ctx, "big", half, computev1alpha1.RecoveryPolicyFenceAndRecover)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "disk"); err != nil {
			return err
		}
		m := w.machine("ends", []*cell{c}, ofClass(big), withVolume("disk"))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		_, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		var others []*computev1alpha1.Machine
		for i := 1; i < len(c.Hosts()); i++ {
			others = append(others, w.machine(fmt.Sprintf("elsewhere-%d", i), []*cell{c}, ofClass(big)))
		}
		// These have room beside a big one, on every host.
		for i := range c.Hosts() {
			others = append(others, w.machine(fmt.Sprintf("beside-%d", i), []*cell{c}))
		}
		beside := false
		for _, o := range others {
			if err := w.create(ctx, o); err != nil {
				return err
			}
			beside = beside || o.Status.Host == h.Name()
		}
		if !beside {
			return w.unexpected("another Machine is on the host "+h.Name(), errors.New("there is none"), 0, w.in(c, "get hostallocations -o yaml"))
		}

		old, next := copyName(m.Name, 1), copyName(m.Name, 2)
		letGo, err := w.on(ctx, w.central, &runtimev1alpha1.MachineInstanceList{}, "central makes the MachineInstance "+next,
			func(o client.Object) bool { return o.GetNamespace() == w.ns && o.GetName() == next },
			func(client.Object) error {
				// The old instance may still be there, but only to be deleted:
				// nobody makes a grant for one of those.
				inst := w.instance(old)
				left := get(ctx, w.central, inst)
				if left == nil && inst.DeletionTimestamp.IsZero() {
					left = errors.New(line(inst) + ", and nobody deletes it")
				} else {
					left = client.IgnoreNotFound(left)
				}
				if err := errors.Join(left,
					isGone(ctx, w.central, w.key(old+"."+volumeName), &runtimev1alpha1.VolumeAttachment{}),
					isGone(ctx, w.central, w.key(old+"."+interfaceName), &runtimev1alpha1.NetworkAttachment{})); err != nil {
					return w.unexpected("when epoch 2 begins, the host has let go of all that epoch 1 had", err, 0, "the lifecycle controller of central")
				}
				return nil
			})
		if err != nil {
			return err
		}
		if err := h.EndMachine(ctx, m.UID); err != nil {
			return err
		}
		if err := errors.Join(letGo(), w.runs(ctx, m, 2)); err != nil {
			return fmt.Errorf("after the end of the VM on %s:\n%w", h.Name(), err)
		}
		if err := w.holds(ctx, m, "disk", 2); err != nil {
			return err
		}
		if m.Status.Host != h.Name() {
			return w.unexpected("the Machine is on "+h.Name()+" again, the only host with room for it", errors.New(machineLine(m)), 0, w.in(c, "get hostallocations -o yaml"))
		}
		runs, err := h.Runs(ctx)
		if err != nil {
			return err
		}
		if err := neverBack(runs, sim.Run{Machine: m.UID, Epoch: 2}); err != nil {
			return w.unexpected("the runtime of "+h.Name()+" was asked for epoch 2, and never for epoch 1 again after that", err, 0)
		}
		for _, o := range others {
			host := o.Status.Host
			if err := w.runs(ctx, o, 1); err != nil {
				return fmt.Errorf("another VM ended, not this Machine's:\n%w", err)
			}
			if o.Status.Host != host {
				return w.unexpected("the Machine "+o.Name+" is still on "+host, errors.New(machineLine(o)), 0)
			}
		}
		return nil
	})

// neverBack: next is among runs, and no earlier epoch of its Machine after it.
func neverBack(runs []sim.Run, next sim.Run) error {
	first := slices.Index(runs, next)
	if first < 0 || slices.ContainsFunc(runs[first:], func(r sim.Run) bool { return r.Machine == next.Machine && r.Epoch < next.Epoch }) {
		return fmt.Errorf("it was asked for %+v", runs)
	}
	return nil
}
