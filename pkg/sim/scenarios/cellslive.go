//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// Two safeguards against a VM that runs twice stand one behind the other. The source has
// let go long before the target is promoted, so without either the scenario still passes.
// It was seen to fail with a source that runs on for a while after its guest left, and
//   - eri/subject, Promote does not ask whether the earlier holders let go: the other
//     host still refuses to resume the guest, as nobody vouches for the last writes. The
//     VM does not run in the other cell, which the scenario misses.
//   - pkg/computelet, memoryMatches accepts any guest as well: the VM runs more than once
//     (handOver).
//
// With both in place, that source alone does no harm, and the scenario passes.
var cellsLive = scenario("cells-live",
	"A host is drained, and its cell has no other place for a VM that the cell may move by itself. The VM goes live to another cell, which runs it from then on, and is not stopped. On the way back central goes away as soon as the guest is on its way: the two cells end the move without it.",
	func(ctx context.Context, w *world) error {
		m, err := w.mayGoLive(ctx)
		if err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, w.cells[0].api, w.cells[1].api)
		if err != nil {
			return err
		}
		if err := w.goesLive(ctx, m, w.cells[0], w.cells[1], stops, nil, nil); err != nil {
			return err
		}
		if err := w.fencedNothing(ctx); err != nil {
			return err
		}

		// Back again. The target's host keeps to itself that it has the guest until
		// central is gone.
		w.atTheEnd(w.env.Central().Start)
		if err := w.goesLive(ctx, m, w.cells[1], w.cells[0], stops, w.env.Central().Stop, w.env.Central().Start); err != nil {
			return fmt.Errorf("central goes away while the guest is on its way:\n%w", err)
		}
		return w.fencedNothing(ctx)
	}, TwoCells, Delegation)

// mayGoLive makes a Machine that runs in the first cell, which may move it by itself, and
// that may go to any cell.
func (w *world) mayGoLive(ctx context.Context) (*computev1alpha1.Machine, error) {
	class, err := w.delegated(ctx, "live", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("256Mi")})
	if err != nil {
		return nil, err
	}
	if err := w.volume(ctx, "vm"); err != nil {
		return nil, err
	}
	m := w.machine("vm", w.cells[:1], withVolume("vm"), ofClass(class))
	if err := w.create(ctx, m); err != nil {
		return nil, err
	}
	for _, c := range w.cells {
		for _, h := range c.Hosts() {
			w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, h, false) })
		}
	}
	return m, w.allow(ctx, m, w.cells...)
}

// fencedNothing: central fenced nothing of the scenario's.
func (w *world) fencedNothing(ctx context.Context) error {
	fences := &runtimev1alpha1.FenceList{}
	if err := w.central.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
		return err
	}
	if len(fences.Items) > 0 {
		return w.unexpected("nothing is fenced", errors.New(line(&fences.Items[0])), 0, w.inCentral("get fences -o yaml"))
	}
	return nil
}

// goesLive drains every host of the cell from, and waits until the VM of m came live to the
// cell to, and nothing of it is left behind. onItsWay, if any, is called after the cell
// gave the VM up and before the other one has it, and back once that does.
func (w *world) goesLive(ctx context.Context, m *computev1alpha1.Machine, from, to *cell, stops *stops, onItsWay, back func(context.Context) error) error {
	if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
		return err
	}
	old, err := w.execution(ctx, from, m)
	if err != nil {
		return err
	}
	check, err := w.watchHandOver(ctx, m, from, to)
	if err != nil {
		return err
	}
	assignment, held, next := copyName(m.Name, m.Status.Epoch), copyName(m.Name, m.Status.DelegatedUpToEpoch+1), m.Status.DelegatedUpToEpoch+2
	look := w.lookBetween(from, to)
	if err := w.drainAll(ctx, from); err != nil {
		return err
	}
	said := []string{from.Name(), "->" + to.Name(), to.Name()}
	if onItsWay != nil {
		said[1] = "[" + said[1] + "]"
		target, err := w.onItsWay(ctx, m, from, to, runtimev1alpha1.HandoverSending, runtimev1alpha1.HandoverLeft)
		if err != nil {
			return err
		}
		if err := onItsWay(ctx); err != nil {
			return err
		}
		if _, err := w.handover(ctx, to, copyName(m.Name, next), runtimev1alpha1.HandoverReceiving); err != nil {
			return w.unexpected("nobody has the VM of "+m.Name+" yet", err, 0, look...)
		}
		if err := target.Resume(ctx); err != nil {
			return err
		}
	}
	var x *runtimev1alpha1.MachineInstance
	if err := w.await(ctx, "the VM of "+m.Name+" runs in "+to.Name(), func() error {
		x = &runtimev1alpha1.MachineInstance{}
		if err := to.api.Get(ctx, w.key(copyName(m.Name, next+1)), x); err != nil {
			return err
		}
		if !running(x) || x.Spec.Role != runtimev1alpha1.RoleExecution {
			return errors.New(line(x))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	if x.Spec.Migration == nil || x.Spec.Migration.ReceiveAttemptID == "" {
		return w.unexpected("the VM of "+m.Name+" came by a live migration", errors.New(line(x)), 0, look...)
	}
	if err := stops.power(old.Name); err != nil {
		return w.unexpected("the VM of "+m.Name+" is not stopped for the move", err, 0, look...)
	}
	if back != nil {
		if err := back(ctx); err != nil {
			return err
		}
	}
	if err := w.moved(ctx, m, next, computev1alpha1.MigrationModeLive, ""); err != nil {
		return err
	}
	if err := check.end(ctx, said...); err != nil {
		return err
	}
	if in, _, err := w.cellOf(ctx, m); err != nil || in.Name() != to.Name() {
		return w.unexpected("the Machine "+m.Name+" is in "+to.Name(), fmt.Errorf("%s: %w", machineLine(m), err), 0, look...)
	}
	for _, name := range []string{assignment, old.Name, held} {
		if err := w.nothingOf(ctx, name, w.cells...); err != nil {
			return err
		}
	}
	for _, h := range from.Hosts() {
		if err := w.leftEmpty(ctx, from, h); err != nil {
			return err
		}
		if err := w.undrain(ctx, from, h); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) lookBetween(from, to *cell) []string {
	return []string{w.in(from, "get machineinstances,volumeattachments -o yaml"), w.in(to, "get machineinstances,volumeattachments -o yaml"), w.inCentral("get machines,machineinstances,fences -o yaml")}
}

func (w *world) drainAll(ctx context.Context, c *cell) error {
	for _, h := range c.Hosts() {
		if err := w.setDrain(ctx, c, h, true); err != nil {
			return err
		}
	}
	return nil
}

// onItsWay waits until the cell from, which is drained, gave the VM of m up, and says one of
// states of it. The host of the cell to that receives it, target, is paused: it keeps to
// itself that it has the guest.
func (w *world) onItsWay(ctx context.Context, m *computev1alpha1.Machine, from, to *cell, states ...runtimev1alpha1.HandoverState) (target *sim.Host, err error) {
	look := w.lookBetween(from, to)
	if err := w.await(ctx, "a host of "+to.Name()+" waits for the VM of "+m.Name, func() error {
		h, err := w.handover(ctx, to, copyName(m.Name, m.Status.DelegatedUpToEpoch+2), runtimev1alpha1.HandoverReceiving)
		if err != nil {
			return err
		}
		if h.Handover.Endpoint == "" || h.HostRef == nil {
			return errors.New("no endpoint yet")
		}
		target = w.hostNamed(to, h.HostRef.Name)
		return nil
	}, look...); err != nil {
		return nil, err
	}
	if err := target.Pause(ctx); err != nil {
		return nil, err
	}
	w.atTheEnd(target.Resume)
	return target, w.await(ctx, from.Name()+" gave the VM of "+m.Name+" up", func() error {
		_, err := w.handover(ctx, from, copyName(m.Name, m.Status.Epoch), states...)
		return err
	}, look...)
}

// handover is the record of the cell c on the assignment called name, whose part in a live
// migration between cells is in one of states.
func (w *world) handover(ctx context.Context, c *cell, name string, states ...runtimev1alpha1.HandoverState) (*runtimev1alpha1.InstanceExecution, error) {
	a := &runtimev1alpha1.MachineInstance{}
	if err := c.api.Get(ctx, w.key(name), a); err != nil {
		return nil, err
	}
	e := a.Status.Execution
	if e == nil || e.Handover == nil {
		return nil, fmt.Errorf("%s: %s takes part in no live migration", line(a), c.Name())
	}
	if !slices.Contains(states, e.Handover.State) {
		return nil, fmt.Errorf("%s: %s says %s of it (%s)", line(a), c.Name(), e.Handover.State, e.Handover.Message)
	}
	return e, nil
}
