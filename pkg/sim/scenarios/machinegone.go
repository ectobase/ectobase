//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// What the network's provider keeps on record of the Machine, and what it answers once it
// dropped that, is not to be seen here: the simulated one keeps its records. The provider's
// own tests show it.
var machineGone = withLoss("machine-gone",
	"A cell is lost, and a Machine that it may move and recover by itself is deleted. Once an operator confirmed that nothing of the cell runs, the Machine goes from central, though the cell still runs its VM and knows nothing of it. Then the VM's host is lost too, and the cell wants to start the VM on another host: the backends refuse it, and nothing starts. Once the cell and the host are back, nothing of the Machine is left there. This shows central's and the cell's side, with whatever providers the environment has.",
	func(ctx context.Context, w *world) error {
		class, err := w.delegated(ctx, "by-cell", smallVM)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "vm"); err != nil {
			return err
		}
		m := w.machine("vm", w.cells[:1], withVolume("vm"), ofClass(class))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		c, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		held, err := w.holdings(ctx)
		if err != nil {
			return err
		}
		assignment := copyName(m.Name, m.Status.Epoch)
		inCell := w.in(c, "get machineinstances,volumeattachments,networkattachments,fences -o yaml")

		w.atTheEnd(func(ctx context.Context) error { return errors.Join(w.readmit(ctx, c), w.returnHost(ctx, c, h)) })
		if err := c.Disconnect(ctx); err != nil {
			return err
		}
		if err := w.central.Delete(ctx, &computev1alpha1.Machine{ObjectMeta: *m.ObjectMeta.DeepCopy()}); err != nil {
			return err
		}
		if err := w.confirm(ctx, c); err != nil {
			return err
		}
		if err := w.await(ctx, "the Machine "+m.Name+" is gone from central", func() error {
			return isGone(ctx, w.central, w.key(m.Name), &computev1alpha1.Machine{})
		}, w.inCentral("get machines,machineinstances,volumeattachments,networkattachments,fences -o yaml")); err != nil {
			return err
		}
		if err := w.nothingOf(ctx, assignment); err != nil {
			return err
		}
		if err := w.copyIn(ctx, c, x.Name, "still runs, as its cell is cut off and knows nothing of the deletion", running); err != nil {
			return err
		}
		if err := w.cutOffAt(ctx, h, held); err != nil {
			return err
		}

		// The late call: the cell recovers the VM by itself, by a right that is over.
		if err := h.Kill(ctx); err != nil {
			return err
		}
		if err := w.await(ctx, "the host "+h.Name()+" is Lost", func() error { return w.lost(ctx, c, h) }, w.in(c, "get host "+h.Name()+" -o yaml")); err != nil {
			return err
		}
		if err := w.await(ctx, "the cell "+c.Name()+" does not get what the VM needs on another host, as its delegation has ended", func() error {
			a := &runtimev1alpha1.MachineInstance{}
			if err := c.api.Get(ctx, w.key(assignment), a); err != nil {
				return err
			}
			if r := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); r == nil || r.Reason != runtimev1alpha1.ReasonDelegationEnded {
				return errors.New(line(a) + "; " + conditions(a.Status.Conditions))
			}
			// It may say so of the epoch that ran, too: only a later one shows the attempt.
			if a.Status.Execution == nil || a.Status.Execution.Epoch <= x.Spec.Epoch {
				return fmt.Errorf("the cell is still at epoch %d", x.Spec.Epoch)
			}
			va := &runtimev1alpha1.VolumeAttachment{}
			if err := c.api.Get(ctx, w.key(copyName(m.Name, a.Status.Execution.Epoch)+"."+volumeName), va); err != nil {
				return err
			}
			if r := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady); r == nil || r.Reason != runtimev1alpha1.ReasonDelegationEnded {
				return errors.New(line(va) + "; " + conditions(va.Status.Conditions))
			}
			return nil
		}, inCell); err != nil {
			return err
		}
		if err := w.ranOnlyOn(ctx, c, m, h); err != nil {
			return err
		}

		if err := w.readmit(ctx, c); err != nil {
			return err
		}
		if err := w.returnHost(ctx, c, h); err != nil {
			return err
		}
		if err := w.nothingOf(ctx, assignment, c); err != nil {
			return err
		}
		if err := w.await(ctx, "nothing of the Machine "+m.Name+" is left in "+c.Name()+", and none of its hosts has a machine", func() error {
			return errors.Join(w.empty(ctx, c.api, leftovers(false)), w.hostsEmpty(ctx, c))
		}, inCell, w.in(c, "get hosts,hostallocations -o yaml")); err != nil {
			return err
		}
		return w.ranOnlyOn(ctx, c, m, h)
	}, TwoHosts, Delegation)

// ranOnlyOn: no host of the cell c but h was ever asked to run m.
func (w *world) ranOnlyOn(ctx context.Context, c *cell, m *computev1alpha1.Machine, h *sim.Host) error {
	for _, o := range c.Hosts() {
		if o.Name() == h.Name() {
			continue
		}
		runs, err := o.Runs(ctx)
		if errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: that no other host was asked to run the VM, as the machine runtime is not simulated")
			return nil
		}
		if err != nil {
			return err
		}
		if slices.ContainsFunc(runs, func(r sim.Run) bool { return r.Machine == m.UID }) {
			return w.unexpected("no host but "+h.Name()+" was asked to run the VM", fmt.Errorf("the runtime of %s was asked to run %+v", o.Name(), runs), 0)
		}
	}
	return nil
}
