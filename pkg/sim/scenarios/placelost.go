//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var placeLost = withLoss("place-lost",
	"A host is drained, and the host with the next places of its VMs is lost, and stays lost. If that is before the old host let go of the VMs, they run on there. If it is after, they start on a host that takes them. One VM is moved by central, and one by its cell. The lost host has nothing of them, so nothing waits for it, and once it is back it takes work again.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		small := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("256Mi")}
		byCell, err := w.delegated(ctx, "by-cell", small)
		if err != nil {
			return err
		}
		byCentral, err := w.class(ctx, "by-central", small, computev1alpha1.RecoveryPolicyFenceAndRecover)
		if err != nil {
			return err
		}
		classes := map[string]string{"by-cell": byCell, "by-central": byCentral}
		// What the old host cannot do before the other one is lost.
		if err := w.placeLost(ctx, classes, "stopped", (*sim.Host).IgnoreStops); err != nil {
			return fmt.Errorf("the host is lost before the VMs have stopped:\n%w", err)
		}
		if err := w.placeLost(ctx, classes, "released", func(h *sim.Host, ctx context.Context, on bool) error {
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

// placeLost drains a host with a Machine of each class, on which stuck keeps the VMs from
// being step, and loses the host that is to take them.
func (w *world) placeLost(ctx context.Context, classes map[string]string, step string, stuck func(*sim.Host, context.Context, bool) error) error {
	c, released := w.cells[0], step == "released"
	var from *sim.Host
	var machines []*computev1alpha1.Machine
	for _, kind := range []string{"by-cell", "by-central"} {
		name, class := kind+"-"+step, classes[kind]
		if err := w.volume(ctx, name); err != nil {
			return err
		}
		m := w.machine(name, w.cells[:1], withVolume(name), ofClass(class))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		if from == nil {
			_, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			from = h
			for _, h := range c.Hosts() { // the others go there too
				if h.Name() != from.Name() {
					w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, h, false) })
					if err := w.setDrain(ctx, c, h, true); err != nil {
						return err
					}
				}
			}
		}
		machines = append(machines, m)
	}
	for _, h := range c.Hosts() {
		if h.Name() != from.Name() {
			if err := w.undrain(ctx, c, h); err != nil {
				return err
			}
		}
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
	places, old, to := map[types.UID]string{}, map[string]types.UID{}, (*sim.Host)(nil)
	look := []string{w.in(c, "get machineinstances -o yaml"), w.inCentral("get machines -o yaml")}
	for _, m := range machines {
		expected := "the VM of " + m.Name + " is told to stop, as a place on another host is held for it"
		if released {
			expected = "the old host is told to let go of " + m.Name + ", as a place on another host is held for it"
		}
		if err := w.await(ctx, expected, func() error {
			held, runs, err := w.placesOf(ctx, c, m)
			if err != nil {
				return err
			}
			switch {
			case held == nil || held.Spec.HostRef == nil:
				return errors.New("no place is held for it")
			case runs == nil:
				return errors.New("nothing of it is on " + from.Name())
			case !released && runs.Spec.Power != runtimev1alpha1.PowerOff, released && runs.DeletionTimestamp.IsZero():
				return errors.New(line(runs))
			case to != nil && to.Name() != held.Spec.HostRef.Name:
				return fmt.Errorf("its place is on %s, and another one is on %s", held.Spec.HostRef.Name, to.Name())
			}
			places[held.UID], old[m.Name] = held.Name, runs.UID
			for _, h := range c.Hosts() {
				if h.Name() == held.Spec.HostRef.Name {
					to = h
				}
			}
			return nil
		}, look...); err != nil {
			return err
		}
	}

	w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, to) })
	if err := to.Kill(ctx); err != nil {
		return err
	}
	if err := w.await(ctx, "the host "+to.Name()+" is Lost", func() error { return w.lost(ctx, c, to) }, w.in(c, "get host "+to.Name()+" -o yaml")); err != nil {
		return err
	}
	if !released {
		// The stop is taken back, and the places are given up.
		for uid, name := range places {
			if err := w.await(ctx, "the place "+name+" on the lost host is given up", func() error { return w.gone(ctx, c, uid, name) }, look...); err != nil {
				return err
			}
		}
	} else if err := w.setDrain(ctx, c, from, false); err != nil { // so that there is a host for them
		return err
	}
	if err := stuck(from, ctx, false); err != nil {
		return err
	}
	for _, m := range machines {
		if err := w.await(ctx, "the VM of "+m.Name+" runs, and not on the lost host "+to.Name(), func() error {
			_, runs, err := w.placesOf(ctx, c, m)
			if err != nil {
				return err
			}
			if runs == nil {
				return errors.New("nothing of it is on a host")
			}
			if !running(runs) || runs.Spec.Power == runtimev1alpha1.PowerOff || !runs.DeletionTimestamp.IsZero() || runs.Spec.HostRef.Name == to.Name() || released == (runs.UID == old[m.Name]) {
				return errors.New(line(runs))
			}
			return nil
		}, look...); err != nil {
			return err
		}
	}
	for uid, name := range places {
		if err := w.await(ctx, "the place "+name+" on the lost host is given up", func() error { return w.gone(ctx, c, uid, name) }, look...); err != nil {
			return err
		}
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
	if err := w.await(ctx, "nothing of the places is left on "+to.Name()+", which is back", func() error { return w.hostEmpty(ctx, c, to.Name()) },
		w.in(c, "get host,hostallocation "+to.Name()+" -o yaml")); err != nil {
		return err
	}
	if err := w.remove(ctx, machines...); err != nil {
		return err
	}
	return w.takesWork(ctx, c, to, classes["by-central"], "after-"+step)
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
	if err := w.volume(ctx, name); err != nil {
		return err
	}
	m := w.machine(name, []*cell{c}, withVolume(name), ofClass(class))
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
