//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var placeLost = withLoss("place-lost",
	"A host is drained, and the host with the next place of its VM is lost, and stays lost. If that is before the old host let go of the VM, it runs on there. If it is after, it starts on a host that takes it. The lost host has nothing of it, so nothing is fenced and nothing waits for it, and once it is back it takes work again.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		class, err := w.class(ctx, "small", smallVM)
		if err != nil {
			return err
		}
		// What the old host cannot do before the other one is lost.
		if err := w.placeLost(ctx, class, "stopped", (*sim.Host).IgnoreStops); err != nil {
			return fmt.Errorf("the host is lost before the VMs have stopped:\n%w", err)
		}
		if err := w.placeLost(ctx, class, "released", func(h *sim.Host, ctx context.Context, on bool) error {
			n := 0
			if on {
				n = 1000
			}
			return h.LoseAnswers(ctx, "DeleteMachine", n)
		}); err != nil {
			return fmt.Errorf("the host is lost after the old one was told to let go of the VMs:\n%w", err)
		}
		return nil
	}, TwoHosts)

// placeLost drains a host with a Machine of class, on which stuck keeps the VM from being
// step, and loses the host that is to take it.
func (w *world) placeLost(ctx context.Context, class, step string, stuck func(*sim.Host, context.Context, bool) error) error {
	c, released := w.cells[0], step == "released"
	m := w.machine("vm-"+step, w.cells[:1], ofClass(class))
	if err := w.create(ctx, m); err != nil {
		return err
	}
	_, from, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}

	if err := stuck(from, ctx, true); errors.Is(err, sim.ErrExternal) {
		leaveOut(ctx, "not checked: the loss of a host with held places, as the machine runtime is not simulated")
		return nil
	} else if err != nil {
		return err
	}
	w.atTheEnd(func(ctx context.Context) error { return stuck(from, ctx, false) })
	w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
	if err := w.setDrain(ctx, c, from, true); err != nil {
		return err
	}
	var held, old *runtimev1alpha1.MachineInstance
	look := []string{w.in(c, "get machineinstances -o yaml"), w.inCentral("get machines -o yaml")}
	expected := "the VM is told to stop, as a place on another host is held for it"
	if released {
		expected = "the old host is told to let go of the VM, as a place on another host is held for it"
	}
	if err := w.await(ctx, expected, func() (err error) {
		if held, old, err = w.placesOf(ctx, c, m); err != nil {
			return err
		}
		switch {
		case held == nil || held.Spec.HostRef == nil:
			return errors.New("no place is held for it")
		case old == nil:
			return errors.New("nothing of it is on " + from.Name())
		case !released && old.Spec.Power != runtimev1alpha1.PowerOff, released && old.DeletionTimestamp.IsZero():
			return errors.New(line(old))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	to := w.hostNamed(c, held.Spec.HostRef.Name)
	givenUp := func() error {
		return w.await(ctx, "the place "+held.Name+" on the lost host is given up", func() error { return w.gone(ctx, c, held.UID, held.Name) }, look...)
	}

	w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, to) })
	if err := to.Kill(ctx); err != nil {
		return err
	}
	if err := w.await(ctx, "the host "+to.Name()+" is Lost", func() error { return w.lost(ctx, c, to) }, w.in(c, "get host "+to.Name()+" -o yaml")); err != nil {
		return err
	}
	if !released {
		// The stop is taken back, and the place is given up.
		if err := givenUp(); err != nil {
			return err
		}
	} else if err := w.setDrain(ctx, c, from, false); err != nil { // so that there is a host for it
		return err
	}
	if err := stuck(from, ctx, false); err != nil {
		return err
	}
	if err := w.await(ctx, "the VM runs, and not on the lost host "+to.Name(), func() error {
		_, runs, err := w.placesOf(ctx, c, m)
		if err != nil {
			return err
		}
		if runs == nil {
			return errors.New("nothing of it is on a host")
		}
		if !running(runs) || runs.Spec.Power == runtimev1alpha1.PowerOff || !runs.DeletionTimestamp.IsZero() || runs.Spec.HostRef.Name == to.Name() || released == (runs.UID == old.UID) {
			return errors.New(line(runs))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	if err := errors.Join(givenUp(), w.notCutOff(ctx, c, m)); err != nil {
		return err
	}
	if err := w.lost(ctx, c, to); err != nil {
		return w.unexpected("the host "+to.Name()+" is still Lost at the end", err, 0, w.in(c, "get host "+to.Name()+" -o yaml"))
	}
	if err := w.undrain(ctx, c, from); err != nil {
		return err
	}
	if err := w.returnHost(ctx, c, to); err != nil {
		return err
	}
	if err := w.await(ctx, "nothing of the place is left on "+to.Name()+", which is back", func() error { return w.hostEmpty(ctx, c, to.Name()) },
		w.in(c, "get host,hostallocation "+to.Name()+" -o yaml")); err != nil {
		return err
	}
	if err := w.remove(ctx, m); err != nil {
		return err
	}
	return w.takesWork(ctx, c, to, class, "after-"+step)
}

// takesWork creates the Machine name where only the host h takes it.
func (w *world) takesWork(ctx context.Context, c *cell, h *sim.Host, class, name string) error {
	for _, other := range c.Hosts() {
		if other.Name() != h.Name() {
			w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, other, false) })
			if err := w.setDrain(ctx, c, other, true); err != nil {
				return err
			}
		}
	}
	m := w.machine(name, []*cell{c}, ofClass(class))
	if err := w.create(ctx, m); err != nil {
		return fmt.Errorf("the host %s is back, and takes work again:\n%w", h.Name(), err)
	}
	if m.Status.Host != h.Name() {
		return w.unexpected("the Machine "+name+" runs on "+h.Name(), errors.New(machineLine(m)), 0, w.inCentral("get machine "+name+" -o yaml"))
	}
	if err := w.remove(ctx, m); err != nil {
		return err
	}
	for _, other := range c.Hosts() {
		if other.Name() != h.Name() {
			if err := w.undrain(ctx, c, other); err != nil {
				return err
			}
		}
	}
	return nil
}

// placesOf returns what the cell c has of the Machine m: the instance that holds its next
// place, and the one with its VM, each nil if there is none.
func (w *world) placesOf(ctx context.Context, c *cell, m *computev1alpha1.Machine) (held, runs *runtimev1alpha1.MachineInstance, err error) {
	all := &runtimev1alpha1.MachineInstanceList{}
	if err := c.api.List(ctx, all, client.InNamespace(w.ns)); err != nil {
		return nil, nil, err
	}
	for i := range all.Items {
		switch x := &all.Items[i]; {
		case x.Spec.MachineRef.Name != m.Name || x.Spec.Role == runtimev1alpha1.RoleAssignment:
		case x.Spec.Reservation != nil:
			held = x
		case x.Spec.HostRef != nil && (runs == nil || runs.Spec.Epoch < x.Spec.Epoch):
			runs = x
		}
	}
	return held, runs, nil
}

// gone is an error as long as the cell c has the instance name with uid.
func (w *world) gone(ctx context.Context, c *cell, uid types.UID, name string) error {
	x := &runtimev1alpha1.MachineInstance{}
	err := isGone(ctx, c.api, w.key(name), x)
	if err == nil || x.UID != "" && x.UID != uid {
		return nil
	}
	return fmt.Errorf("%w: %s", err, line(x))
}

// lost is an error unless the cell c declared h lost.
func (w *world) lost(ctx context.Context, c *cell, h *sim.Host) error {
	host := &runtimev1alpha1.Host{}
	if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
		return err
	}
	if !meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionLost) {
		return errors.New(condition(host.Status.Conditions, runtimev1alpha1.ConditionLost))
	}
	return nil
}
