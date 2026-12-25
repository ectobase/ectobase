//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// A VM that does not run, in a cell without room for it: the cell gives it back, and
// central places it like a new one. cell-full has the other case, a VM that runs.

var fullAtStart = scenario("full-at-start",
	"Central places two new VMs that their cell may recover by itself in a cell with room for one. The other one never started, so its cell looks once and gives it back at once, and it starts in another cell, without a Fence. Nothing of it stays behind.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		here, there := w.cells[0], w.cells[1]
		half, err := w.more(ctx, here, false)
		if err != nil {
			return err
		}
		if _, err := w.fill(ctx, here, half, len(here.Hosts())-1); err != nil {
			return err
		}
		m, err := w.twoForOne(ctx, here, half)
		if err != nil {
			return err
		}
		was := *m.Status.DeepCopy()
		if err := w.allow(ctx, m, w.cells...); err != nil {
			return err
		}
		if err := w.startsIn(ctx, m, there, was.DelegatedUpToEpoch+1); err != nil {
			return fmt.Errorf("%s has no room for %s, which never ran:\n%w", here.Name(), m.Name, err)
		}
		if err := w.neverRanIn(ctx, m, here); err != nil {
			return err
		}
		for epoch := was.Epoch; epoch <= was.Epoch+1; epoch++ {
			if err := w.nothingOf(ctx, copyName(m.Name, epoch), w.cells...); err != nil {
				return err
			}
		}
		return w.fencedNothing(ctx)
	}, TwoCells, TwoHosts, Delegation)

// fill has a Machine of its own on each of n hosts of c, and returns them. Each takes
// resources, which is more than half of a host.
func (w *world) fill(ctx context.Context, c *cell, resources corev1.ResourceList, n int) ([]*computev1alpha1.Machine, error) {
	class, err := w.class(ctx, "fills-"+c.Name(), resources)
	if err != nil {
		return nil, err
	}
	var all []*computev1alpha1.Machine
	for i := range n {
		m := w.machine(fmt.Sprintf("%s-%d", c.Name(), i), []*cell{c}, ofClass(class))
		if err := w.create(ctx, m); err != nil {
			return nil, err
		}
		all = append(all, m)
	}
	return all, nil
}

// twoForOne creates two delegated Machines at once that may only go to c, which has room for
// one of them, and returns the one that got none. Central places both there: it counts the
// room by class, and learns that a VM of another class took it only once that has its host.
func (w *world) twoForOne(ctx context.Context, c *cell, resources corev1.ResourceList) (*computev1alpha1.Machine, error) {
	var classes []string
	for _, name := range []string{"one", "other"} {
		class, err := w.delegated(ctx, name, resources)
		if err != nil {
			return nil, err
		}
		classes = append(classes, class)
	}
	for try := range 10 {
		var two []*computev1alpha1.Machine
		for i, class := range classes {
			name := fmt.Sprintf("vm-%d-%d", try, i)
			if err := w.volume(ctx, name); err != nil {
				return nil, err
			}
			two = append(two, w.machine(name, []*cell{c}, withVolume(name), ofClass(class)))
		}
		for _, m := range two {
			if err := w.central.Create(ctx, m); err != nil {
				return nil, err
			}
		}
		var first, second *computev1alpha1.Machine
		if err := w.await(ctx, "one of the Machines "+two[0].Name+" and "+two[1].Name+" runs", func() error {
			for i, m := range two {
				if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
					return err
				}
				if m.Status.State == computev1alpha1.MachineStateRunning {
					first, second = m, two[1-i]
					return nil
				}
			}
			return fmt.Errorf("%s; %s", machineLine(two[0]), machineLine(two[1]))
		}, w.inCentral("get machineinstances -o yaml"), w.in(c, "get machineinstances -o yaml")); err != nil {
			return nil, err
		}
		// Whether the cell had it at all. Its assignment may be gone again already.
		if err := w.central.Get(ctx, w.key(second.Name), second); err != nil {
			return nil, err
		}
		a := &runtimev1alpha1.MachineInstance{}
		err := w.central.Get(ctx, w.key(copyName(second.Name, 1)), a)
		if client.IgnoreNotFound(err) != nil {
			return nil, err
		}
		if err != nil || a.Spec.CellRef != nil {
			return second, nil
		}
		if err := w.remove(ctx, first, second); err != nil {
			return nil, err
		}
	}
	return nil, w.unexpected("central places two Machines of two classes in "+c.Name()+" that are created at once", errors.New("it placed only one of them, ten times"), 0)
}

// startsIn waits until m runs in c, at an epoch of a delegation of its own whose first is
// epoch: central has placed it anew.
func (w *world) startsIn(ctx context.Context, m *computev1alpha1.Machine, c *cell, epoch int64) error {
	if err := w.await(ctx, fmt.Sprintf("the Machine %s runs in %s at epoch %d", m.Name, c.Name(), epoch), func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Epoch != epoch || m.Status.Host == "" {
			return errors.New(machineLine(m))
		}
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"), w.inCentral("get machineinstances -o yaml")); err != nil {
		return err
	}
	in, _, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	if in.Name() != c.Name() {
		return w.unexpected("the Machine "+m.Name+" runs in "+c.Name(), errors.New(machineLine(m)), 0, w.inCentral("get machineinstances -o yaml"))
	}
	return nil
}

// neverRanIn checks that no host of c was ever asked to run m.
func (w *world) neverRanIn(ctx context.Context, m *computev1alpha1.Machine, c *cell) error {
	for _, h := range c.Hosts() {
		runs, err := h.Runs(ctx)
		if err != nil {
			return err
		}
		for _, r := range runs {
			if r.Machine == m.UID {
				return w.unexpected("the Machine "+m.Name+" was never started in "+c.Name(), fmt.Errorf("the host %s was asked to run it at epoch %d", h.Name(), r.Epoch), 0)
			}
		}
	}
	return nil
}

// lostInFullCell is a delegated Machine on a host of a cell whose other hosts have no room
// for it, and which may go to both cells.
type lostInFullCell struct {
	here, there *cell
	m           *computev1alpha1.Machine
	from        *sim.Host
	// was is m's status while it runs there.
	was computev1alpha1.MachineStatus
	// fillers take the room of the other hosts here, and of all hosts there if full is set.
	fillersHere, fillersThere []*computev1alpha1.Machine
}

func (w *world) lostInFullCell(ctx context.Context, full bool) (*lostInFullCell, error) {
	if err := w.offlineOnly(ctx); err != nil {
		return nil, err
	}
	l := &lostInFullCell{here: w.cells[0], there: w.cells[1]}
	half, err := w.more(ctx, l.here, false)
	if err != nil {
		return nil, err
	}
	class, err := w.delegated(ctx, "vm", half)
	if err != nil {
		return nil, err
	}
	if err := w.volume(ctx, "vm"); err != nil {
		return nil, err
	}
	l.m = w.machine("vm", []*cell{l.here}, withVolume("vm"), ofClass(class))
	if err := w.create(ctx, l.m); err != nil {
		return nil, err
	}
	if l.fillersHere, err = w.fill(ctx, l.here, half, len(l.here.Hosts())-1); err != nil {
		return nil, err
	}
	if full {
		if l.fillersThere, err = w.fill(ctx, l.there, half, len(l.there.Hosts())); err != nil {
			return nil, err
		}
	}
	if err := w.allow(ctx, l.m, w.cells...); err != nil {
		return nil, err
	}
	if err := w.central.Get(ctx, w.key(l.m.Name), l.m); err != nil {
		return nil, err
	}
	if _, l.from, err = w.cellOf(ctx, l.m); err != nil {
		return nil, err
	}
	l.was = *l.m.Status.DeepCopy()
	w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, l.here, l.from) })
	return l, nil
}

// cutOffAndGivenBack kills m's host, and waits until its cell gives m back. By then the Fence
// of the lost host is Complete. then happens at that moment.
func (w *world) cutOffAndGivenBack(ctx context.Context, l *lostInFullCell, then func() error) error {
	assignment := copyName(l.m.Name, l.was.Epoch)
	wait, err := w.on(ctx, l.here.api, &runtimev1alpha1.MachineInstanceList{}, l.here.Name()+" gives the Machine "+l.m.Name+" back, whose host is lost",
		func(o client.Object) bool {
			i, ok := o.(*runtimev1alpha1.MachineInstance)
			return ok && i.Namespace == w.ns && i.Name == assignment && i.Status.Execution.GivenBack()
		},
		func(client.Object) error {
			if err := then(); err != nil {
				return err
			}
			fences := &runtimev1alpha1.FenceList{}
			if err := l.here.api.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
				return err
			}
			for i := range fences.Items {
				if f := &fences.Items[i]; f.Spec.MachineRef.UID == l.m.UID && meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete) {
					return nil
				}
			}
			return w.unexpected("the lost host is cut off before "+l.m.Name+" is given back", fmt.Errorf("%d Fences, and none of it that is Complete", len(fences.Items)), 0, w.in(l.here, "get fences -o yaml"))
		})
	if err != nil {
		return err
	}
	if err := l.from.Kill(ctx); err != nil {
		return err
	}
	return wait()
}

// wentToTheOther waits until m runs in the other cell, and checks that its own cell started
// nothing more of it, that central cut nobody off, and that nothing stays behind.
func (w *world) wentToTheOther(ctx context.Context, l *lostInFullCell) error {
	if err := w.startsIn(ctx, l.m, l.there, l.was.DelegatedUpToEpoch+1); err != nil {
		return err
	}
	lastRun := l.was.Epoch + 1
	for _, h := range l.here.Hosts() {
		runs, err := h.Runs(ctx)
		if err != nil {
			return err
		}
		for _, r := range runs {
			if r.Machine == l.m.UID && r.Epoch > lastRun {
				return w.unexpected(l.here.Name()+" does not start the Machine that it gave back", fmt.Errorf("the host %s was asked to run it at epoch %d", h.Name(), r.Epoch), 0)
			}
		}
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := w.central.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
		return err
	}
	for i := range fences.Items {
		if f := &fences.Items[i]; f.Spec.MachineRef.UID == l.m.UID {
			return w.unexpected("central cuts nobody off", errors.New(line(f)), 0, w.inCentral("get fences -o yaml"))
		}
	}
	if err := w.returnHost(ctx, l.here, l.from); err != nil {
		return err
	}
	for epoch := l.was.Epoch; epoch <= lastRun+1; epoch++ {
		if err := w.nothingOf(ctx, copyName(l.m.Name, epoch), w.cells...); err != nil {
			return err
		}
	}
	return w.oneWriter(ctx)
}

var cellFullHostLost = withLoss("cell-full-host-lost",
	"A host is lost, and no other host of its cell has room for its VM, which the cell recovers by itself. The cell cuts the host off, looks once, and gives the VM back at once. At that moment another VM there makes room, and the lost host comes back: the cell starts nothing any more. Central, which cuts nobody off, starts the VM in another cell, and nothing of it stays behind.",
	func(ctx context.Context, w *world) error {
		l, err := w.lostInFullCell(ctx, false)
		if err != nil {
			return err
		}
		if err := w.cutOffAndGivenBack(ctx, l, func() error {
			return errors.Join(w.central.Delete(ctx, l.fillersHere[0]), l.from.Start(ctx))
		}); err != nil {
			return err
		}
		return w.wentToTheOther(ctx, l)
	}, TwoCells, TwoHosts, Delegation)

var cellFullCentralAway = withLoss("cell-full-central-away",
	"Central is away while a cell cuts off a lost host and has no room for its VM. The cell gives the VM back, and does not start it, also when it has room again. Once central is back, it starts the VM in another cell.",
	func(ctx context.Context, w *world) error {
		l, err := w.lostInFullCell(ctx, false)
		if err != nil {
			return err
		}
		w.atTheEnd(w.env.Central().Start)
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		if err := w.cutOffAndGivenBack(ctx, l, func() error { return l.from.Start(ctx) }); err != nil {
			return fmt.Errorf("while central is away:\n%w", err)
		}
		if err := w.inService(ctx, l.here, l.from); err != nil {
			return err
		}
		if err := w.stays(ctx, 20*time.Second, "the cell starts nothing of "+l.m.Name+", although the host that returned has room", func() error {
			a := &runtimev1alpha1.MachineInstance{}
			if err := l.here.api.Get(ctx, w.key(copyName(l.m.Name, l.was.Epoch)), a); err != nil {
				return err
			}
			if !a.Status.Execution.GivenBack() {
				return errors.New(line(a))
			}
			return isGone(ctx, l.here.api, w.key(copyName(l.m.Name, a.Status.Execution.Epoch)), &runtimev1alpha1.MachineInstance{})
		}, w.in(l.here, "get machineinstances -o yaml")); err != nil {
			return err
		}
		if err := w.env.Central().Start(ctx); err != nil {
			return err
		}
		return w.wentToTheOther(ctx, l)
	}, TwoCells, TwoHosts, Delegation)

var noCellHasRoom = withLoss("no-cell-has-room",
	"A host is lost, and neither its cell nor any other one has room for its VM. The cell gives the VM back, and it waits in central, which says why and hands it to nobody. Then another cell has room, and it starts there.",
	func(ctx context.Context, w *world) error {
		l, err := w.lostInFullCell(ctx, true)
		if err != nil {
			return err
		}
		if err := w.cutOffAndGivenBack(ctx, l, func() error { return nil }); err != nil {
			return err
		}
		next := copyName(l.m.Name, l.was.DelegatedUpToEpoch+1)
		waits := func() error {
			i := &runtimev1alpha1.MachineInstance{}
			if err := w.central.Get(ctx, w.key(next), i); err != nil {
				return err
			}
			if i.Spec.CellRef != nil || !meta.IsStatusConditionFalse(i.Status.Conditions, runtimev1alpha1.ConditionScheduled) {
				return errors.New(line(i))
			}
			return nil
		}
		look := w.inCentral("get machineinstances -o yaml")
		if err := w.await(ctx, "no cell has room for "+next+", and it says so", waits, look); err != nil {
			return err
		}
		if err := w.stays(ctx, 20*time.Second, next+" waits in central, and no cell gets it", waits, look); err != nil {
			return err
		}
		if err := w.remove(ctx, l.fillersThere[0]); err != nil {
			return err
		}
		return w.wentToTheOther(ctx, l)
	}, TwoCells, TwoHosts, Delegation)

// manyInFullCell is variant 8 of the full cell's design.
var manyInFullCell = withLoss("cell-full-many-lost",
	"A host with four VMs is lost, and its cell has room for one of them and another cell for two. Each runs once wherever there is room, and one waits, until there is more.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		here, there := w.cells[0], w.cells[1]
		small, err := w.delegated(ctx, "small", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: *quantity(512 << 20)})
		if err != nil {
			return err
		}
		// A host has 4 CPUs, so each of these leaves room for one of the small ones.
		three := corev1.ResourceList{corev1.ResourceCPU: *quantity(3), corev1.ResourceMemory: *quantity(512 << 20)}
		lost := here.Hosts()[0]
		var all []*computev1alpha1.Machine
		for i := range 4 {
			name := fmt.Sprintf("vm-%d", i)
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			all = append(all, w.machine(name, []*cell{here}, withVolume(name), ofClass(small)))
		}
		if err := w.together(ctx, here, lost, all...); err != nil {
			return err
		}
		if _, err := w.fill(ctx, here, three, len(here.Hosts())-1); err != nil {
			return err
		}
		more, err := w.fill(ctx, there, three, len(there.Hosts()))
		if err != nil {
			return err
		}
		for _, m := range all {
			if err := w.allow(ctx, m, w.cells...); err != nil {
				return err
			}
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, here, lost) })
		if err := lost.Kill(ctx); err != nil {
			return err
		}
		look := []string{w.inCentral("get machines,machineinstances -o yaml"), w.in(here, "get machineinstances,hostallocations -o yaml"), w.in(there, "get machineinstances,hostallocations -o yaml")}
		run := func(want int) func() error {
			return func() error {
				var on []string
				for _, m := range all {
					if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
						return err
					}
					if m.Status.State == computev1alpha1.MachineStateRunning && m.Status.Host != "" && m.Status.Host != lost.Name() {
						on = append(on, m.Name+" on "+m.Status.Host)
					}
				}
				if len(on) != want {
					return fmt.Errorf("%d run: %v", len(on), on)
				}
				return nil
			}
		}
		if err := w.await(ctx, "three of the four VMs run again", run(3), look...); err != nil {
			return err
		}
		if err := w.stays(ctx, 20*time.Second, "the fourth waits", run(3), look...); err != nil {
			return err
		}
		if err := w.remove(ctx, more[0]); err != nil {
			return err
		}
		if err := w.await(ctx, "all four VMs run", run(4), look...); err != nil {
			return err
		}
		return w.oneWriter(ctx)
	}, TwoCells, TwoHosts, Delegation)

var cellFullPluginsOut = scenario("cell-full-plugins-out",
	"The only host with room in a cell cannot take a new VM at the moment: its volume plugin fails its check, then its network plugin, then the network's provider does not answer. That is no lack of room. The cell keeps each VM, although another cell has room, and starts it once all is well.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		here := w.cells[0]
		half, err := w.more(ctx, here, false)
		if err != nil {
			return err
		}
		if _, err := w.fill(ctx, here, half, len(here.Hosts())-1); err != nil {
			return err
		}
		class, err := w.delegated(ctx, "vm", half)
		if err != nil {
			return err
		}
		network := &networkingv1alpha1.NetworkAttachmentClass{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, network); err != nil {
			return err
		}
		provider := w.env.Provider(network.Spec.Plugin)
		for _, fault := range []struct {
			name, says string
			begin, end func(*sim.Host) error
		}{
			{"volume", "fails its check", func(h *sim.Host) error { return h.FailsCheck(ctx, sim.VolumePlugin, true) }, func(h *sim.Host) error { return h.FailsCheck(ctx, sim.VolumePlugin, false) }},
			{"network", "fails its check", func(h *sim.Host) error { return h.FailsCheck(ctx, sim.NetworkPlugin, true) }, func(h *sim.Host) error { return h.FailsCheck(ctx, sim.NetworkPlugin, false) }},
		} {
			free, err := w.freeHost(ctx, here)
			if err != nil {
				return err
			}
			name := "no-" + fault.name + "-plugin"
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			w.atTheEnd(func(context.Context) error { return fault.end(free) })
			if err := fault.begin(free); err != nil {
				return err
			}
			if err := w.pluginReady(ctx, here, free, fault.name, false); err != nil {
				return err
			}
			m := w.machine(name, []*cell{here}, withVolume(name), ofClass(class))
			if err := w.central.Create(ctx, m); err != nil {
				return err
			}
			if err := w.waitsInItsCell(ctx, here, m, fault.says); err != nil {
				return err
			}
			if fault.name == "network" {
				// Now the plugin is well, but nobody answers for the network.
				w.atTheEnd(provider.Start)
				if err := provider.Stop(ctx); err != nil {
					return err
				}
				if err := w.missing(ctx, network.Spec.Plugin); err != nil {
					return err
				}
				if err := fault.end(free); err != nil {
					return err
				}
				if err := w.pluginReady(ctx, here, free, fault.name, true); err != nil {
					return err
				}
				if err := w.waitsInItsCell(ctx, here, m, "provider"); err != nil {
					return err
				}
				if err := provider.Start(ctx); err != nil {
					return err
				}
			} else if err := fault.end(free); err != nil {
				return err
			}
			if err := w.startsIn(ctx, m, here, 1); err != nil {
				return fmt.Errorf("the host %s can take %s again:\n%w", free.Name(), m.Name, err)
			}
			if err := w.remove(ctx, m); err != nil {
				return err
			}
		}
		return w.fencedNothing(ctx)
	}, TwoCells, TwoHosts, Delegation)

// freeHost is the host of c that has nothing.
func (w *world) freeHost(ctx context.Context, c *cell) (free *sim.Host, err error) {
	err = w.await(ctx, "a host of "+c.Name()+" has nothing", func() error {
		var why []error
		for _, h := range c.Hosts() {
			e := w.hostEmpty(ctx, c, h.Name())
			if e == nil {
				free = h
				return nil
			}
			why = append(why, e)
		}
		return errors.Join(why...)
	}, w.in(c, "get hosts,hostallocations -o yaml"))
	return free, err
}

// pluginReady waits until h says of its plugin, "volume" or "network", whether that passes
// its check.
func (w *world) pluginReady(ctx context.Context, c *cell, h *sim.Host, plugin string, ready bool) error {
	return w.await(ctx, fmt.Sprintf("the host %s says of its %s plugins that they are ready: %t", h.Name(), plugin, ready), func() error {
		host := &runtimev1alpha1.Host{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
			return err
		}
		t := runtimev1alpha1.ConditionNetworkPluginsReady
		if plugin == "volume" {
			t = runtimev1alpha1.ConditionVolumePluginsReady
		}
		if meta.IsStatusConditionTrue(host.Status.Conditions, t) != ready {
			return errors.New(condition(host.Status.Conditions, t))
		}
		return nil
	}, w.in(c, "get host "+h.Name()+" -o yaml"))
}

// waitsInItsCell waits until the first execution of m has no host in c for what is out at
// the moment, lets m go to every cell, and checks that c does not give it back.
func (w *world) waitsInItsCell(ctx context.Context, c *cell, m *computev1alpha1.Machine, says string) error {
	look := w.in(c, "get machineinstances -o yaml")
	waits := func() error {
		m.Status.Epoch = 1
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		k := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
		if k == nil || k.Reason != runtimev1alpha1.ReasonProviderIneligible || !strings.Contains(k.Message, says) {
			return errors.New(line(x))
		}
		return nil
	}
	if err := w.await(ctx, "the execution of "+m.Name+" waits in "+c.Name()+", as something there "+says, waits, look); err != nil {
		return err
	}
	if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
		return err
	}
	if err := w.allow(ctx, m, w.cells...); err != nil {
		return err
	}
	return w.stays(ctx, 20*time.Second, c.Name()+" keeps the Machine "+m.Name, waits, look)
}

// stays checks for the time d that a condition which holds goes on to hold.
func (w *world) stays(ctx context.Context, d time.Duration, expected string, check func() error, look ...string) error {
	for end := time.Now().Add(d); time.Now().Before(end); {
		if err := check(); err != nil {
			return w.unexpected(expected, err, 0, look...)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return nil
}

// mostHandovers is how often within the two minutes of no-cell-fits the VM may change hands.
const mostHandovers = 6

var noCellFits = scenario("no-cell-fits",
	"Every cell has room for a VM, but no host has the volume plugin that its disk needs, which central does not know. Each cell gives the VM back. It changes hands only a few times a minute, and starts once a host has the plugin.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		for _, c := range w.cells {
			for _, h := range c.Hosts() {
				w.atTheEnd(func(ctx context.Context) error { return h.LacksDriver(ctx, false) })
				if err := h.LacksDriver(ctx, true); err != nil {
					return err
				}
				if err := w.await(ctx, "no plugin of the host "+h.Name()+" serves the simulated storage", func() error {
					host := &runtimev1alpha1.Host{}
					if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
						return err
					}
					for _, p := range host.Status.VolumePlugins {
						if slices.Contains(p.Drivers, "fake") {
							return fmt.Errorf("%s does", p.Name)
						}
					}
					return nil
				}, w.in(c, "get host "+h.Name()+" -o yaml")); err != nil {
					return err
				}
			}
		}
		class, err := w.delegated(ctx, "vm", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: *quantity(512 << 20)})
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "vm"); err != nil {
			return err
		}
		m := w.machine("vm", w.cells, withVolume("vm"), ofClass(class))
		if err := w.central.Create(ctx, m); err != nil {
			return err
		}
		had := map[int64]string{} // the cell of each assignment
		const long = 2 * time.Minute
		for end := time.Now().Add(long); time.Now().Before(end); {
			all := &runtimev1alpha1.MachineInstanceList{}
			if err := w.central.List(ctx, all, client.InNamespace(w.ns)); err != nil {
				return err
			}
			for _, a := range all.Items {
				if a.Spec.CellRef != nil {
					had[a.Spec.Epoch] = a.Spec.CellRef.Name
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
		var order []string
		for _, epoch := range slices.Sorted(maps.Keys(had)) {
			order = append(order, had[epoch])
		}
		note(ctx, "within %s the VM changed hands %d times: %v", long, len(had), order)
		if len(had) < len(w.cells) {
			return w.unexpected("central tries every cell", fmt.Errorf("it tried %v", order), 0, w.inCentral("get machineinstances -o yaml"))
		}
		if len(had) > mostHandovers {
			return w.unexpected(fmt.Sprintf("the VM changes hands at most %d times in %s", mostHandovers, long), fmt.Errorf("it did %d times: %v", len(had), order), 0, w.inCentral("get machineinstances -o yaml"))
		}
		if err := w.cells[0].Hosts()[0].LacksDriver(ctx, false); err != nil {
			return err
		}
		return w.await(ctx, "the VM starts, as a host has the plugin now", func() error {
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			if m.Status.State != computev1alpha1.MachineStateRunning {
				return errors.New(machineLine(m))
			}
			return nil
		}, w.inCentral("get machine,machineinstances -o yaml"))
	}, TwoCells, Delegation)
