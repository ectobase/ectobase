//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var offOnItsWay = scenario("off-on-its-way",
	"A VM is on its way to another cell, and nobody has it at that moment. Now its owner switches it off. The cell that takes it over carries that out, and the old cell does not start it again. Switched on again, the VM runs in the new cell.",
	func(ctx context.Context, w *world) error {
		m, err := w.mayGoLive(ctx)
		if err != nil {
			return err
		}
		from, to := w.cells[0], w.cells[1]
		check, err := w.watchHandOver(ctx, m, from, to)
		if err != nil {
			return err
		}
		if err := w.drainAll(ctx, from); err != nil {
			return err
		}
		old, next := copyName(m.Name, m.Status.Epoch), m.Status.DelegatedUpToEpoch+2
		target, err := w.onItsWay(ctx, m, from, to, runtimev1alpha1.HandoverSending, runtimev1alpha1.HandoverLeft)
		if err != nil {
			return err
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOff); err != nil {
			return err
		}
		if err := w.copyIn(ctx, to, copyName(m.Name, next), "is to be off", func(a *runtimev1alpha1.MachineInstance) bool {
			return a.Spec.Power == runtimev1alpha1.PowerOff
		}); err != nil {
			return err
		}
		if err := target.Resume(ctx); err != nil {
			return err
		}
		if err := w.reaches(ctx, m, computev1alpha1.MachineStateStopped, next); err != nil {
			return err
		}
		if err := w.nothingOf(ctx, old, from); err != nil {
			return err
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOn); err != nil {
			return err
		}
		if err := w.runs(ctx, m, next); err != nil {
			return err
		}
		if in, _, err := w.cellOf(ctx, m); err != nil || in.Name() != to.Name() {
			return w.unexpected("the Machine "+m.Name+" is in "+to.Name(), fmt.Errorf("%s: %w", machineLine(m), err), 0, w.lookBetween(from, to)...)
		}
		if err := w.fencedNothing(ctx); err != nil {
			return err
		}
		return check.end(ctx, from.Name(), "[->"+to.Name()+"]", to.Name())
	}, TwoCells, Delegation)

var nextCell = withLoss("next-cell",
	"The cell that a VM is to go to live is lost before the guest is sent. The VM runs on where it is all the while, also when an operator confirms that nothing runs in the lost cell. Then a third cell may have it: it goes there, at an epoch above the range that the lost cell was prepared for. The lost cell comes back, drops what it had of the VM, and takes a new one.",
	func(ctx context.Context, w *world) error {
		m, err := w.mayGoLive(ctx)
		if err != nil {
			return err
		}
		from, first, second := w.cells[0], w.cells[1], w.cells[2]
		if err := w.allow(ctx, m, from, first); err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, from.api)
		if err != nil {
			return err
		}
		old, err := w.execution(ctx, from, m)
		if err != nil {
			return err
		}
		// No host of the first cell gets to where it says that it can receive.
		for _, h := range first.Hosts() {
			if err := h.LoseAnswers(ctx, "PrepareMigration", 1000); errors.Is(err, sim.ErrExternal) {
				leaveOut(ctx, "not checked: the loss of the new cell, as the machine runtime is not simulated")
				return nil
			} else if err != nil {
				return err
			}
			w.atTheEnd(func(ctx context.Context) error { return h.LoseAnswers(ctx, "PrepareMigration", 0) })
		}
		check, err := w.watchHandOver(ctx, m, from, second)
		if err != nil {
			return err
		}
		if err := w.drainAll(ctx, from); err != nil {
			return err
		}
		prepared := m.Status.DelegatedUpToEpoch + 2
		look := append(w.lookBetween(from, first), w.in(second, "get machineinstances,volumeattachments -o yaml"))
		if err := w.await(ctx, first.Name()+" prepares to receive the VM of "+m.Name, func() error {
			_, err := w.handover(ctx, first, copyName(m.Name, prepared), runtimev1alpha1.HandoverReceiving)
			return err
		}, look...); err != nil {
			return err
		}

		w.atTheEnd(func(ctx context.Context) error {
			errs := []error{w.readmit(ctx, first)}
			for _, h := range first.Hosts() {
				errs = append(errs, w.returnHost(ctx, first, h))
			}
			return errors.Join(errs...)
		})
		check.lose(first.Hosts()...)
		for _, h := range first.Hosts() {
			if err := h.Kill(ctx); err != nil {
				return err
			}
		}
		if err := first.Disconnect(ctx); err != nil {
			return err
		}
		if err := w.confirm(ctx, first); err != nil {
			return err
		}
		// What it was prepared for was never valid: it ends alone, and nobody is cut off.
		if err := w.nothingOf(ctx, copyName(m.Name, prepared)); err != nil {
			return fmt.Errorf("after the operator confirmed that nothing of the cell %s runs:\n%w", first.Name(), err)
		}
		if err := w.fencedNothing(ctx); err != nil {
			return err
		}
		if now, err := w.execution(ctx, from, m); err != nil {
			return err
		} else if now.UID != old.UID || !running(now) {
			return w.unexpected("the VM of "+m.Name+" runs on in "+from.Name(), errors.New(line(now)), 0, look...)
		}
		if err := w.allow(ctx, m, from, second); err != nil {
			return err
		}
		if err := w.await(ctx, "the VM of "+m.Name+" runs in "+second.Name(), func() error {
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Epoch <= prepared+1 {
				return errors.New(machineLine(m) + "; " + conditions(m.Status.Conditions))
			}
			x, err := w.execution(ctx, second, m)
			if err != nil {
				return err
			}
			if !running(x) || x.Spec.Migration == nil || x.Spec.Migration.ReceiveAttemptID == "" {
				return errors.New(line(x))
			}
			return nil
		}, look...); err != nil {
			return err
		}
		if err := stops.power(old.Name); err != nil {
			return w.unexpected("the VM of "+m.Name+" is not stopped for the move", err, 0, look...)
		}
		if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration); c != nil {
			note(ctx, "Migration says: %s", c.Message)
		}
		if err := w.fencedNothing(ctx); err != nil {
			return err
		}
		if err := check.end(ctx, from.Name(), "->"+second.Name(), second.Name()); err != nil {
			return err
		}

		// Back again, the first cell still has its copies of the range and the instance
		// that waited for the guest.
		if err := w.readmit(ctx, first); err != nil {
			return err
		}
		for _, h := range first.Hosts() {
			if err := h.LoseAnswers(ctx, "PrepareMigration", 0); err != nil {
				return err
			}
			if err := w.returnHost(ctx, first, h); err != nil {
				return err
			}
		}
		for _, epoch := range []int64{prepared, prepared + 1} {
			if err := w.nothingOf(ctx, copyName(m.Name, epoch), first); err != nil {
				return err
			}
		}
		if err := w.volume(ctx, "vm2"); err != nil {
			return err
		}
		next := w.machine("vm2", w.cells[1:2], withVolume("vm2"), ofClass(m.Spec.MachineClassRef.Name))
		if err := w.create(ctx, next); err != nil {
			return fmt.Errorf("a new VM in the cell %s, which was lost:\n%w", first.Name(), err)
		}
		return w.fencedNothing(ctx)
	}, ThreeCells, Delegation)

// confirm waits until central declared the cell c lost, and has the operator say that
// nothing of it runs.
func (w *world) confirm(ctx context.Context, c *cell) error {
	return w.await(ctx, "central declares the cell "+c.Name()+" lost", func() error {
		cc := &computev1alpha1.ComputeCell{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: c.Name()}, cc); err != nil {
			return err
		}
		loss := computev1alpha1.LossID(cc)
		if loss == "" {
			return errors.New(conditions(cc.Status.Conditions))
		}
		return w.annotate(ctx, w.central, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
	}, w.inCentral("get computecell "+c.Name()+" -o yaml"))
}
