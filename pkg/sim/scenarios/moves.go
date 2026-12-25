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
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var drain = scenario("drain",
	"Machines whose storage forbids live migration move offline: to another cell that their selector names, and away from a host that is drained, one after the other. The host takes Machines again after the drain.",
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
		seen, err := w.watchMoves(ctx)
		if err != nil {
			return err
		}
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
		if err := w.runs(ctx, stays, 1); err != nil {
			return fmt.Errorf("another Machine moved:\n%w", err)
		}
		if err := w.undrain(ctx, here, other); err != nil {
			return err
		}

		// Both are on h now. A new Machine starts meanwhile, on the other host.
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
		if err := seen.offlineOneByOne(w); err != nil {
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

// leave waits until the drain of from has moved machines to the host to, offline and with
// the reason, and until from is empty and says that it is drained.
func (w *world) leave(ctx context.Context, c *cell, from, to *sim.Host, machines ...*computev1alpha1.Machine) error {
	refused, err := w.refusedLive(ctx)
	if err != nil {
		return err
	}
	for _, m := range machines {
		if err := w.moved(ctx, m, m.Status.Epoch+1, computev1alpha1.MigrationModeOffline, refused); err != nil {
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

// refusesLive waits until the grant of m's volume says that its class forbids live
// migration. The one in the cell says only that there is none.
func (w *world) refusesLive(ctx context.Context, m *computev1alpha1.Machine) error {
	c, _, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	name := copyName(m.Name, m.Status.Epoch) + "." + volumeName
	for where, api := range map[string]client.Client{"central": w.central, c.Name(): c.api} {
		if err := w.await(ctx, "in "+where+", the VolumeAttachment "+name+" is ready and forbids live migration (in central: ClassDisallows)", func() error {
			va := &runtimev1alpha1.VolumeAttachment{}
			if err := api.Get(ctx, w.key(name), va); err != nil {
				return err
			}
			if va.Status.Phase != runtimev1alpha1.GrantPhaseReady || va.Status.LiveMigration || api == w.central && va.Status.LiveMigrationRefusal != runtimev1alpha1.LiveMigrationRefusalClassDisallows {
				return fmt.Errorf("status.phase is %q, status.liveMigration %t, and status.liveMigrationRefusal %q", va.Status.Phase, va.Status.LiveMigration, va.Status.LiveMigrationRefusal)
			}
			return nil
		}, w.inCentral("get volumeattachment "+name+" -o yaml"), w.in(c, "get volumeattachment "+name+" -o yaml")); err != nil {
			return err
		}
	}
	return nil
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
	old := copyName(m.Name, m.Status.Epoch)
	if err := w.allow(ctx, m, c); err != nil {
		return err
	}
	if err := w.migrate(ctx, m, mode); err != nil {
		return err
	}
	if err := w.moved(ctx, m, m.Status.Epoch+1, mode, ""); err != nil {
		return fmt.Errorf("an operator asked for a move, and the selector allows %s only:\n%w", c.Name(), err)
	}
	if now, _, err := w.cellOf(ctx, m); err != nil {
		return err
	} else if now != c {
		return w.unexpected(fmt.Sprintf("the Machine %s moved to %s, the only cell that its selector allows", m.Name, c.Name()),
			fmt.Errorf("it is in %s", now.Name()), 0, w.inCentral("get machineinstances -o yaml"))
	}
	// Each epoch of the Machine is one of its volume.
	if err := w.holds(ctx, m, m.Name, m.Status.Epoch); err != nil {
		return err
	}
	return w.nothingOf(ctx, old, from)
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

// attempts are the migrations that central showed in the scenario.
type attempts struct {
	mu sync.Mutex
	// live are the Machines with a live one.
	live []string
	// drains are the Machines that a drain moves now, and most how many there were at once.
	drains map[string]bool
	most   int
	moved  map[string]bool
}

func (w *world) watchMoves(ctx context.Context) (*attempts, error) {
	a := &attempts{drains: map[string]bool{}, moved: map[string]bool{}}
	ctx, cancel := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { cancel(); return nil })
	events, err := w.central.Watch(ctx, &computev1alpha1.MachineList{}, client.InNamespace(w.ns))
	if err != nil {
		return nil, err
	}
	go func() {
		defer events.Stop()
		for e := range events.ResultChan() {
			if m, ok := e.Object.(*computev1alpha1.Machine); ok {
				a.see(m)
			}
		}
	}()
	return a, nil
}

func (a *attempts) see(m *computev1alpha1.Machine) {
	a.mu.Lock()
	defer a.mu.Unlock()
	st := m.Status.Migration
	if !computev1alpha1.MigrationActive(st) {
		delete(a.drains, m.Name)
		return
	}
	if st.Mode == computev1alpha1.MigrationModeLive {
		a.live = append(a.live, m.Name)
	}
	if st.Trigger == computev1alpha1.MigrationTriggerDrain {
		a.drains[m.Name], a.moved[m.Name] = true, true
		a.most = max(a.most, len(a.drains))
	}
}

// offlineOneByOne: no migration was live, not even one that was given up, and the drain
// moved two Machines, one after the other.
func (a *attempts) offlineOneByOne(w *world) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.live) > 0 || len(a.moved) != 2 || a.most != 1 {
		return w.unexpected("no migration is live, and the drain moves two Machines, one at a time",
			fmt.Errorf("live ones of %v; the drain moved %d, up to %d at once", a.live, len(a.moved), a.most), 0, "the lifecycle controller of central")
	}
	return nil
}

// allow makes cells the only ones that m's selector allows. Nothing moves by that alone.
func (w *world) allow(ctx context.Context, m *computev1alpha1.Machine, cells ...*cell) error {
	base := m.DeepCopy()
	m.Spec.CellSelector = w.machine("", cells).Spec.CellSelector
	return w.central.Patch(ctx, m, client.MergeFrom(base))
}
