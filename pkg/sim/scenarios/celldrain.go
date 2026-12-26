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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var cellDrain = scenario("cell-drain",
	"A host is drained with VMs that cannot move live. One of them fits on no other host: it runs on untouched, and the cell says why. The other one moves inside the cell, and is stopped only once its new place is held. Once there is room, the first one follows.",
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
		small, err := w.class(ctx, "small", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("256Mi")})
		if err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, c.api)
		if err != nil {
			return err
		}
		// A big one on each host, as two do not fit on one, and a small one beside one of them.
		on := map[string][]*computev1alpha1.Machine{}
		var from *sim.Host
		for i := range len(c.Hosts()) + 1 {
			name, class := fmt.Sprintf("vm-%d", i), big
			if i == len(c.Hosts()) {
				class = small
			}
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			m := w.machine(name, w.cells[:1], withVolume(name), ofClass(class))
			if err := w.create(ctx, m); err != nil {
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
		stuck, goes := on[from.Name()][0], on[from.Name()][1]
		first, err := w.execution(ctx, c, stuck)
		if err != nil {
			return err
		}

		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		if err := w.noPlaceIn(ctx, c, stuck, first.Name, stops); err != nil {
			return fmt.Errorf("the host %s is drained, and no other has room for %s:\n%w", from.Name(), stuck.Name, err)
		}
		if err := w.leftForAPlace(ctx, c, goes, from, stops); err != nil {
			return fmt.Errorf("the drain of %s goes on with the next Machine:\n%w", from.Name(), err)
		}
		if err := stops.of(first.Name); err != nil {
			return w.unexpected("the VM of "+stuck.Name+" runs on", err, 0, w.in(c, "get machineinstances -o yaml"))
		}

		// The big ones of the other hosts go: now there is room.
		for host, machines := range on {
			if host != from.Name() {
				if err := w.remove(ctx, machines...); err != nil {
					return err
				}
			}
		}
		if err := w.leftForAPlace(ctx, c, stuck, from, stops); err != nil {
			return fmt.Errorf("another host has room for %s now:\n%w", stuck.Name, err)
		}
		return w.leftEmpty(ctx, c, from)
	}, TwoHosts)

var drainNoPlaces = scenario("drain-no-places",
	"A host is drained with three VMs that fit nowhere else, and a small one that does. One Machine of a cell looks for a place at a time. Each of the three gets its answer all the same: its cell says that it has no place, and central that no other cell has one. They run on untouched, and the small one moves.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		c := w.cells[0]
		from := c.Hosts()[0]
		// A host has 4 CPUs and 8 GiB. Every other one keeps 1.5 GiB.
		memory := func(mebibytes int64) corev1.ResourceList {
			return corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: *quantity(mebibytes << 20)}
		}
		big, err := w.class(ctx, "big", memory(2048))
		if err != nil {
			return err
		}
		small, err := w.class(ctx, "small", memory(1024))
		if err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, c.api)
		if err != nil {
			return err
		}
		var all []*computev1alpha1.Machine
		for i, class := range []string{big, big, big, small} {
			name := fmt.Sprintf("vm-%d", i)
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			all = append(all, w.machine(name, []*cell{c}, withVolume(name), ofClass(class)))
		}
		if err := w.together(ctx, c, from, all...); err != nil {
			return err
		}
		if _, err := w.fill(ctx, c, memory(6656), len(c.Hosts())-1); err != nil {
			return err
		}
		stuck, goes := all[:3], all[3]

		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		for _, m := range stuck {
			if err := w.noPlaceIn(ctx, c, m, w.run(m, 1), stops); err != nil {
				return fmt.Errorf("the host %s is drained, and three of its VMs fit nowhere:\n%w", from.Name(), err)
			}
		}
		if err := w.leftForAPlace(ctx, c, goes, from, stops); err != nil {
			return fmt.Errorf("the drain of %s goes on with the VM that fits elsewhere:\n%w", from.Name(), err)
		}
		for _, m := range stuck {
			if err := w.staysPut(ctx, m, stops); err != nil {
				return fmt.Errorf("no cell has room for three VMs of a drained host:\n%w", err)
			}
		}
		return nil
	}, TwoHosts)

// noPlaceIn waits until the assignment of the Machine m says that its cell c has no place
// for it, also in central. vm, which runs m, is not stopped for that.
func (w *world) noPlaceIn(ctx context.Context, c *cell, m *computev1alpha1.Machine, vm string, stops *stops) error {
	assignment := copyName(m.Name, m.Status.Epoch)
	// Central shows what the cell says.
	for where, api := range map[string]client.Client{c.Name(): c.api, "central": w.central} {
		if err := w.await(ctx, fmt.Sprintf("in %s, the assignment %s says that its cell has no place for it (LocalRecovery is NoPlaceInCell), and its VM runs on", where, assignment), func() error {
			if err := stops.of(vm); err != nil {
				return err
			}
			a := &runtimev1alpha1.MachineInstance{}
			if err := api.Get(ctx, w.key(assignment), a); err != nil {
				return err
			}
			if c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "NoPlaceInCell" {
				return errors.New(condition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery))
			}
			return nil
		}, w.in(c, "get machineinstances -o yaml"), w.inCentral("get machineinstance "+assignment+" -o yaml")); err != nil {
			return err
		}
	}
	return nil
}

// execution is what runs now of the Machine m, in its cell c.
func (w *world) execution(ctx context.Context, c *cell, m *computev1alpha1.Machine) (*runtimev1alpha1.MachineInstance, error) {
	a, x := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}
	if err := c.api.Get(ctx, w.key(copyName(m.Name, m.Status.Epoch)), a); err != nil {
		return nil, err
	}
	if a.Status.Execution == nil {
		return nil, fmt.Errorf("the assignment %s has no execution; %s", a.Name, conditions(a.Status.Conditions))
	}
	return x, c.api.Get(ctx, w.key(copyName(m.Name, a.Status.Execution.Epoch)), x)
}

// leftForAPlace waits until the cell c moved the Machine m away from the host
// from, and checks that the old VM was stopped only once the new one had its host, and
// that nothing of the old one is left.
func (w *world) leftForAPlace(ctx context.Context, c *cell, m *computev1alpha1.Machine, from *sim.Host, stops *stops) error {
	var x *runtimev1alpha1.MachineInstance
	look := []string{w.in(c, "get machineinstances -o yaml"), w.in(c, "get hostallocations -o yaml")}
	if err := w.await(ctx, "the Machine "+m.Name+" runs on another host of "+c.Name()+" than "+from.Name(), func() (err error) {
		if x, err = w.execution(ctx, c, m); err != nil {
			return err
		}
		if !running(x) || x.Spec.HostRef == nil || x.Spec.HostRef.Name == from.Name() {
			return errors.New(line(x))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	old := copyName(m.Name, x.Spec.Epoch-1)
	host, err := stops.reservedFirst(w, old)
	if err != nil {
		return err
	}
	if host != x.Spec.HostRef.Name {
		return w.unexpected("the Machine "+m.Name+" runs on the host that was held for it, "+host, errors.New(line(x)), 0, look...)
	}
	if err := w.nothingOf(ctx, old, c); err != nil {
		return err
	}
	return w.runs(ctx, m, 1) // central shows the new host
}
