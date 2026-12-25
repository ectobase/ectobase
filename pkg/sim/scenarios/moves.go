//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var drain = scenario("drain",
	"Machines whose storage forbids live migration move offline: to another cell that their selector names, by central, and away from a host that is drained, by their cell, one after the other. The host takes Machines again after the drain.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		here, there := w.cells[0], w.cells[1]
		var machines []*computev1alpha1.Machine
		for _, name := range []string{"stays", "moves"} {
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			machines = append(machines, w.machine(name, w.cells[:1], withVolume(name)))
		}
		stays, moves := machines[0], machines[1]

		for _, m := range machines {
			if err := w.create(ctx, m); err != nil {
				return err
			}
		}
		if err := w.refusesLive(ctx, moves); err != nil {
			return err
		}

		// To the other cell and back, by the selector alone. The way back leads beside
		// the other Machine, as the only other host is drained.
		_, h, err := w.cellOf(ctx, stays)
		if err != nil {
			return err
		}
		other := here.Hosts()[0]
		if other.Name() == h.Name() {
			other = here.Hosts()[1]
		}
		for _, one := range []*sim.Host{h, other} {
			w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, here, one, false) })
		}
		if err := w.move(ctx, moves, there); err != nil {
			return err
		}
		if err := w.setDrain(ctx, here, other, true); err != nil {
			return err
		}
		if err := w.drained(ctx, here, other); err != nil {
			return err
		}
		if err := w.move(ctx, moves, here); err != nil {
			return err
		}
		if err := w.runsAt(ctx, stays, 1); err != nil {
			return fmt.Errorf("another Machine moved:\n%w", err)
		}
		if err := w.undrain(ctx, here, other); err != nil {
			return err
		}

		// Both are on h now. A new Machine starts meanwhile, on the other host.
		oneByOne, err := w.watchPlaces(ctx, here)
		if err != nil {
			return err
		}
		if err := w.setDrain(ctx, here, h, true); err != nil {
			return err
		}
		third := w.machine("new", w.cells[:1])
		if err := w.create(ctx, third); err != nil {
			return fmt.Errorf("a new Machine, while %s is drained:\n%w", h.Name(), err)
		}
		if err := w.leave(ctx, here, h, other, machines...); err != nil {
			return err
		}
		if err := oneByOne(len(machines)); err != nil {
			return err
		}

		// Everything is on the other host. h takes it all once its drain is over.
		if err := w.undrain(ctx, here, h); err != nil {
			return err
		}
		if err := w.setDrain(ctx, here, other, true); err != nil {
			return err
		}
		return w.leave(ctx, here, other, h, append(machines, third)...)
	}, TwoHosts, TwoCells)

// leave waits until the drain of from has moved machines to the host to, where each has its
// next run, and until from is empty and says that it is drained.
func (w *world) leave(ctx context.Context, c *cell, from, to *sim.Host, machines ...*computev1alpha1.Machine) error {
	for _, m := range machines {
		if err := w.runsAt(ctx, m, w.count(m)+1); err != nil {
			return fmt.Errorf("the host %s is drained:\n%w", from.Name(), err)
		}
		if m.Status.Host != to.Name() {
			return w.unexpected(fmt.Sprintf("the Machine %s left the drained host %s for %s, the only other one of %s", m.Name, from.Name(), to.Name(), c.Name()),
				fmt.Errorf("it is on %s", m.Status.Host), 0, w.inCentral("get machineinstances -o yaml"))
		}
	}
	return w.leftEmpty(ctx, c, from)
}

// leftEmpty waits until the host h of c, which is drained, says so, and until nothing is
// on it. Its report of that comes from time to time, and may be older than the drain's end.
func (w *world) leftEmpty(ctx context.Context, c *cell, h *sim.Host) error {
	if err := w.drained(ctx, c, h); err != nil {
		return err
	}
	return w.await(ctx, "nothing is on the drained host "+h.Name(), func() error { return w.hostEmpty(ctx, c, h.Name()) },
		w.in(c, "get host,hostallocation "+h.Name()+" -o yaml"))
}

// offlineOnly gives the scenario's volumes a class like the one they have, but without
// live migration.
func (w *world) offlineOnly(ctx context.Context) error {
	class := &storagev1alpha1.VolumeClass{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: w.volumeClass}, class); err != nil {
		return err
	}
	class.ObjectMeta = metav1.ObjectMeta{Name: w.ns + "-offline"}
	class.Spec.LiveMigration = false
	if err := w.central.Create(ctx, class); err != nil {
		return err
	}
	w.classes, w.volumeClass = append(w.classes, class), class.Name
	return nil
}

// refusesLive waits until the grant of m's volume in central says that the volume's class
// forbids live migration, and that of the execution that there is none.
func (w *world) refusesLive(ctx context.Context, m *computev1alpha1.Machine) error {
	c, run, err := w.executionOf(ctx, m)
	if err != nil {
		return err
	}
	base, own := copyName(m.Name, m.Status.Epoch)+"."+volumeName, run+"."+volumeName
	return w.await(ctx, fmt.Sprintf("the VolumeAttachment %s in central forbids live migration (ClassDisallows), and %s in %s is ready without it", base, own, c.Name()), func() error {
		in, at := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.VolumeAttachment{}
		if err := errors.Join(w.central.Get(ctx, w.key(base), in), c.api.Get(ctx, w.key(own), at)); err != nil {
			return err
		}
		if in.Status.LiveMigration || in.Status.LiveMigrationRefusal != runtimev1alpha1.LiveMigrationRefusalClassDisallows || at.Status.Phase != runtimev1alpha1.GrantPhaseReady || at.Status.LiveMigration {
			return fmt.Errorf("in central, status.liveMigration is %t and status.liveMigrationRefusal %q; in the cell, status.phase is %q and status.liveMigration %t",
				in.Status.LiveMigration, in.Status.LiveMigrationRefusal, at.Status.Phase, at.Status.LiveMigration)
		}
		return nil
	}, w.inCentral("get volumeattachment "+base+" -o yaml"), w.in(c, "get volumeattachment "+own+" -o yaml"))
}

// migrate asks for a migration of m from its epoch, as an operator does. Where to is the
// scheduler's choice.
func (w *world) migrate(ctx context.Context, m *computev1alpha1.Machine, mode computev1alpha1.MigrationMode) error {
	return w.central.Patch(ctx, m, client.RawPatch(mergePatch, fmt.Appendf(nil, `{"metadata":{"annotations":{%q:"%d",%q:%q}}}`,
		computev1alpha1.AnnotationMigrate, m.Status.Epoch, computev1alpha1.AnnotationMigrateMode, mode)))
}

// move moves m, whose volume has its name, offline to c, by making that the only cell
// its selector allows. It checks that m's grants came along and that nothing stayed behind.
func (w *world) move(ctx context.Context, m *computev1alpha1.Machine, c *cell) error {
	return w.moveTo(ctx, m, c, computev1alpha1.MigrationModeOffline)
}

// moveTo is move in mode.
func (w *world) moveTo(ctx context.Context, m *computev1alpha1.Machine, c *cell, mode computev1alpha1.MigrationMode) error {
	from, _, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	n := w.count(m)
	old := []string{copyName(m.Name, m.Status.Epoch), w.run(m, n)}
	if err := w.allow(ctx, m, c); err != nil {
		return err
	}
	if err := w.migrate(ctx, m, mode); err != nil {
		return err
	}
	n++
	w.newRange(m, n, true)
	old = append(old, copyName(m.Name, w.rangeOf(m).epoch-1)) // it held the place
	if err := w.moved(ctx, m, w.rangeOf(m).epoch, mode, ""); err != nil {
		return fmt.Errorf("an operator asked for a move, and the selector allows %s only:\n%w", c.Name(), err)
	}
	if err := w.runsAt(ctx, m, n); err != nil {
		return err
	}
	if now, _, err := w.cellOf(ctx, m); err != nil {
		return err
	} else if now != c {
		return w.unexpected(fmt.Sprintf("the Machine %s moved to %s, the only cell that its selector allows", m.Name, c.Name()),
			fmt.Errorf("it is in %s", now.Name()), 0, w.inCentral("get machineinstances -o yaml"))
	}
	if err := w.holds(ctx, m, m.Name, n); err != nil {
		return err
	}
	for _, name := range old {
		if err := w.nothingOf(ctx, name, from, c); err != nil {
			return err
		}
	}
	return nil
}

// nothingOf waits until nothing is left of the copy name of a Machine, one that it left
// or one that only held a place for it: neither in central nor in cells, nor room on a
// host.
func (w *world) nothingOf(ctx context.Context, name string, cells ...*cell) error {
	look := []string{w.inCentral("get machineinstances,volumeattachments,networkattachments -o yaml")}
	apis := map[string]client.Client{"central": w.central}
	for _, c := range cells {
		apis[c.Name()] = c.api
		look = append(look, w.in(c, "get hostallocations -o yaml"))
	}
	return w.await(ctx, "nothing is left of "+name+", and no host holds room for it", func() error {
		var left []error
		for where, api := range apis {
			for object, o := range map[string]client.Object{name: &runtimev1alpha1.MachineInstance{}, name + "." + volumeName: &runtimev1alpha1.VolumeAttachment{}, name + "." + interfaceName: &runtimev1alpha1.NetworkAttachment{}} {
				if err := isGone(ctx, api, w.key(object), o); err != nil {
					left = append(left, fmt.Errorf("%s: %w", where, err))
				}
			}
		}
		for _, c := range cells {
			records := &runtimev1alpha1.HostAllocationList{}
			if err := c.api.List(ctx, records); err != nil {
				return err
			}
			for _, r := range records.Items {
				for _, e := range r.Spec.Entries {
					if e.Instance.Namespace == w.ns && e.Instance.Name == name {
						left = append(left, fmt.Errorf("%s: the HostAllocation %s still holds room for it", c.Name(), r.Name))
					}
				}
			}
		}
		return errors.Join(left...)
	}, look...)
}

// moved waits until a migration brought m to epoch in mode, and says so. why is part of
// what it says.
func (w *world) moved(ctx context.Context, m *computev1alpha1.Machine, epoch int64, mode computev1alpha1.MigrationMode, why string) error {
	if err := w.runs(ctx, m, epoch); err != nil {
		return err
	}
	begins := strings.ToLower(string(mode))
	return w.await(ctx, fmt.Sprintf("the Machine %s says that it moved %s (Migration is Succeeded) %s", m.Name, begins, why), func() error {
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration)
		if c == nil || c.Reason != computev1alpha1.ReasonSucceeded || !strings.HasPrefix(c.Message, begins) || !strings.Contains(c.Message, why) {
			return errors.New(condition(m.Status.Conditions, computev1alpha1.ConditionMigration))
		}
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"))
}

func (w *world) setDrain(ctx context.Context, c *cell, h *sim.Host, on bool) error {
	host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.Name()}}
	return c.api.Patch(ctx, host, client.RawPatch(mergePatch, fmt.Appendf(nil, `{"spec":{"drain":%t}}`, on)))
}

// drained waits until the host says that its drain is done.
func (w *world) drained(ctx context.Context, c *cell, h *sim.Host) error {
	return w.drainSays(ctx, c, h, "is Drained", func(c *metav1.Condition) bool { return c != nil && c.Status == metav1.ConditionTrue })
}

// undrain ends the drain of h, and waits until h says nothing of it any more.
func (w *world) undrain(ctx context.Context, c *cell, h *sim.Host) error {
	if err := w.setDrain(ctx, c, h, false); err != nil {
		return err
	}
	return w.drainSays(ctx, c, h, "says nothing of a drain any more", func(c *metav1.Condition) bool { return c == nil })
}

// drainSays waits until the Host's condition Drained is as check wants it.
func (w *world) drainSays(ctx context.Context, c *cell, h *sim.Host, expected string, check func(*metav1.Condition) bool) error {
	return w.await(ctx, "the host "+h.Name()+" "+expected, func() error {
		host := &runtimev1alpha1.Host{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
			return err
		}
		if !check(meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionDrained)) {
			return errors.New(condition(host.Status.Conditions, runtimev1alpha1.ConditionDrained))
		}
		return nil
	}, w.in(c, "get host "+h.Name()+" -o yaml"))
}

// watchPlaces watches from now on for which Machines the cell c holds a next place. The
// returned func is an error unless it did so for as many as moved, and for one at a time.
func (w *world) watchPlaces(ctx context.Context, c *cell) (oneByOne func(moved int) error, err error) {
	var mu sync.Mutex
	held, all, most := map[string]bool{}, map[types.UID]bool{}, 0
	ctx, cancel := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { cancel(); return nil })
	events, err := c.api.Watch(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(w.ns))
	if err != nil {
		return nil, err
	}
	go func() {
		defer events.Stop()
		for e := range events.ResultChan() {
			i, ok := e.Object.(*runtimev1alpha1.MachineInstance)
			if !ok {
				continue
			}
			mu.Lock()
			if delete(held, i.Name); e.Type != watch.Deleted && i.Spec.Reservation != nil {
				held[i.Name], all[i.Spec.MachineRef.UID] = true, true
				most = max(most, len(held))
			}
			mu.Unlock()
		}
	}()
	return func(moved int) error {
		mu.Lock()
		defer mu.Unlock()
		if len(all) != moved || most != 1 {
			return w.unexpected(fmt.Sprintf("the drain moves %d Machines, one at a time", moved), fmt.Errorf("it held places for %d, and for up to %d at once", len(all), most), 0,
				w.in(c, "get machineinstances -o yaml"), "the lifecycle controller of "+c.Name())
		}
		return nil
	}, nil
}

// allow makes cells the only ones that m's selector allows. Nothing moves by that alone.
func (w *world) allow(ctx context.Context, m *computev1alpha1.Machine, cells ...*cell) error {
	base := m.DeepCopy()
	m.Spec.CellSelector = w.machine("", cells).Spec.CellSelector
	return w.central.Patch(ctx, m, client.MergeFrom(base))
}
