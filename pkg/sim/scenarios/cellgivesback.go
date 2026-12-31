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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// A VM that does not run, in a cell without room for it: the cell gives it back, and
// central places it like a new one. cell-full has the other case, a VM that runs.

var fullAtStart = scenario("full-at-start",
	"Central places two new VMs in a cell with room for one. The other one never started, so its cell looks once and gives it back at once, and it starts in another cell, without a Fence. Nothing of it stays behind.",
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
	}, TwoCells, TwoHosts)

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

// twoForOne creates two Machines at once that may only go to c, which has room for
// one of them, and returns the one that got none. Central places both there: it counts the
// room by class, and learns that a VM of another class took it only once that has its host.
func (w *world) twoForOne(ctx context.Context, c *cell, resources corev1.ResourceList) (*computev1alpha1.Machine, error) {
	var classes []string
	for _, name := range []string{"one", "other"} {
		class, err := w.class(ctx, name, resources)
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
	// more is how many times it ran again there.
	more int64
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
	class, err := w.class(ctx, "vm", half)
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
	w.returnAtTheEnd(l.here, l.from)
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
			// Before then, by which the Fence may end.
			fences := &runtimev1alpha1.FenceList{}
			if err := l.here.api.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
				return err
			}
			for i := range fences.Items {
				if f := &fences.Items[i]; f.Spec.MachineRef.UID == l.m.UID && meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete) {
					return then()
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
	lastRun := l.was.Epoch + 1 + l.more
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
	"A host is lost, and no other host of its cell has room for its VM. The cell cuts the host off, looks once, and gives the VM back at once. At that moment another VM there makes room, and the lost host comes back: the cell starts nothing any more. Central, which cuts nobody off, starts the VM in another cell, and nothing of it stays behind.",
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
	}, TwoCells, TwoHosts)

// keptWithoutRoom kills m's host, waits until its cell has cut that off and says that it
// keeps m, as no host has room and central cannot be reached, and checks that it stays so.
func (w *world) keptWithoutRoom(ctx context.Context, l *lostInFullCell) error {
	if err := l.from.Kill(ctx); err != nil {
		return err
	}
	run := l.was.Epoch + 2 + l.more
	kept := func() error {
		a, x, f := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.Fence{}
		if err := errors.Join(l.here.api.Get(ctx, w.key(copyName(l.m.Name, l.was.Epoch)), a), l.here.api.Get(ctx, w.key(copyName(l.m.Name, run)), x),
			l.here.api.Get(ctx, w.key(fenceName(l.m, run-1)), f)); err != nil {
			return err
		}
		c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		if a.Status.Execution.Release != nil || a.Status.Execution.Epoch != run || x.Spec.HostRef != nil || !x.DeletionTimestamp.IsZero() ||
			!meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete) || c == nil || c.Reason != runtimev1alpha1.ReasonCentralUnavailable {
			return fmt.Errorf("%s; %s; %s; %s", line(a), conditions(a.Status.Conditions), line(x), line(f))
		}
		return nil
	}
	look := w.in(l.here, "get machineinstances,fences -o yaml")
	what := l.here.Name() + " keeps the Machine " + l.m.Name + ", for which no host has room, and says that central cannot be reached"
	if err := w.await(ctx, what, kept, look); err != nil {
		return err
	}
	return w.stays(ctx, 20*time.Second, what, kept, look)
}

// startsAgainThere has m's host return, and waits until m runs there, in its own cell.
func (w *world) startsAgainThere(ctx context.Context, l *lostInFullCell) error {
	l.more++
	if err := l.from.Start(ctx); err != nil {
		return err
	}
	return w.copyIn(ctx, l.here, copyName(l.m.Name, l.was.Epoch+1+l.more), "is Running on "+l.from.Name()+", which has room again",
		func(i *runtimev1alpha1.MachineInstance) bool { return running(i) && i.Status.Host == l.from.Name() })
}

var cellFullCentralAway = withLoss("cell-full-central-away",
	"Central is away while a cell cuts off a lost host and has no room for its VM. The cell keeps the VM and says why, and starts it as soon as the host is back. Then the host is lost again. Once central is back and there is still no room, the cell gives the VM back, and it starts in another cell.",
	func(ctx context.Context, w *world) error {
		l, err := w.lostInFullCell(ctx, false)
		if err != nil {
			return err
		}
		w.atTheEnd(w.env.Central().Start)
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		if err := w.keptWithoutRoom(ctx, l); err != nil {
			return err
		}
		if err := w.startsAgainThere(ctx, l); err != nil {
			return err
		}
		if err := w.keptWithoutRoom(ctx, l); err != nil {
			return fmt.Errorf("the host %s is lost again:\n%w", l.from.Name(), err)
		}
		if err := w.env.Central().Start(ctx); err != nil {
			return err
		}
		return w.wentToTheOther(ctx, l)
	}, TwoCells, TwoHosts)

// A VM that waits in its cell without a host is the cell's like one that runs: if central
// ends the cell's right to it, it starts there no more.
var cellFullCellLost = withLoss("cell-full-cell-lost",
	"A cell is cut off from central, loses a host, and has no room for its VM, so it keeps the VM. Central declares the cell lost, an operator confirms it, and the VM runs in another cell. Then the host is back, and the lost cell has room: the storage refuses the VM there and the network has cut it off, so it does not start. Once the cell is connected again, it removes what it kept.",
	func(ctx context.Context, w *world) error {
		l, err := w.lostInFullCell(ctx, false)
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.readmit(ctx, l.here) })
		if err := l.here.Disconnect(ctx); err != nil {
			return err
		}
		if err := w.keptWithoutRoom(ctx, l); err != nil {
			return err
		}
		if err := w.confirm(ctx, l.here); err != nil {
			return err
		}
		if err := w.runs(ctx, l.m, l.was.DelegatedUpToEpoch+1); err != nil {
			return err
		}
		if err := w.startsIn(ctx, l.m, l.there, l.was.DelegatedUpToEpoch+1); err != nil {
			return err
		}
		if err := l.from.Start(ctx); err != nil {
			return err
		}
		run := copyName(l.m.Name, l.was.Epoch+2)
		refused := func() error {
			x, va, na := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}
			if err := errors.Join(l.here.api.Get(ctx, w.key(run), x), l.here.api.Get(ctx, w.key(run+"."+volumeName), va),
				l.here.api.Get(ctx, w.key(run+"."+interfaceName), na)); err != nil {
				return err
			}
			// The provider may come to the grant before the host is back, or by the binding to it.
			// The second is refused in Authorized too.
			ready := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady)
			refused := ready != nil && ready.Status == metav1.ConditionFalse &&
				(ready.Reason == runtimev1alpha1.ReasonDelegationEnded || ready.Reason == runtimev1alpha1.ReasonDelegatedToAnother)
			if running(x) || x.Spec.HostRef == nil || x.Spec.HostRef.Name != l.from.Name() || !refused || meta.IsStatusConditionTrue(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized) {
				return fmt.Errorf("%s; %s", line(x), line(va))
			}
			all, err := w.holdings(ctx)
			if err != nil {
				return err
			}
			// The storage may list the disk's attachment still: a client of it is what could write.
			disk, nic := volumeAttached(va), networkAttached(na)
			_, onHosts := holders(all, disk.id)
			backends, _ := holders(all, nic.id)
			if len(onHosts)+len(backends) > 0 {
				return fmt.Errorf("the disk's attachment %s is with %q, and the interface's %s with %q", disk.id, onHosts, nic.id, backends)
			}
			return w.oneWriter(ctx)
		}
		what := "the lost cell " + l.here.Name() + " has room for " + run + " and gives it the host, the storage refuses that, no host has its disk, and the network has cut its interface off"
		look := w.in(l.here, "get machineinstances,volumeattachments,networkattachments -o yaml")
		if err := w.await(ctx, what, refused, look); err != nil {
			return err
		}
		if err := w.stays(ctx, 20*time.Second, what, refused, look); err != nil {
			return err
		}

		if err := w.readmit(ctx, l.here); err != nil {
			return err
		}
		for epoch := l.was.Epoch; epoch <= l.was.Epoch+2; epoch++ {
			if err := w.nothingOf(ctx, copyName(l.m.Name, epoch), l.here); err != nil {
				return err
			}
		}
		return w.startsIn(ctx, l.m, l.there, l.was.DelegatedUpToEpoch+1)
	}, TwoCells, TwoHosts)

var noCellHasRoom = withLoss("no-cell-has-room",
	"A host is lost, and neither its cell nor any other one has room for its VM. The cell gives the VM back, and it waits in central, which says why and hands it to nobody. Once another cell has room, it starts there at once: central's back-off is only for room that no host confirms.",
	func(ctx context.Context, w *world) error {
		l, err := w.lostInFullCell(ctx, true)
		if err != nil {
			return err
		}
		if err := w.cutOffAndGivenBack(ctx, l, func() error { return nil }); err != nil {
			return err
		}
		next := copyName(l.m.Name, l.was.DelegatedUpToEpoch+1)
		waits := func() error { return w.waitsForACell(ctx, next) }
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
	}, TwoCells, TwoHosts)

// manyInFullCell is variant 8 of the full cell's design.
var manyInFullCell = withLoss("cell-full-many-lost",
	"A host with four VMs is lost, and its cell has room for one of them and another cell for two. Each runs once wherever there is room, and one waits, until there is more.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		here, there := w.cells[0], w.cells[1]
		small, err := w.class(ctx, "small", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: *quantity(512 << 20)})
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
		w.returnAtTheEnd(here, lost)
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
	}, TwoCells, TwoHosts)

var cellFullPluginsOut = scenario("cell-full-plugins-out",
	"A cell's only host with room is not healthy for a new VM, as the volume plugin fails its check there, then the network plugin, then the volume plugin of every host. Such a host does not count: the cell gives each VM back at once, and it starts in another cell. Then the network plugin fails on every host of all cells: the VM waits in central, goes to no cell, and starts as soon as one host is well.",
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
		class, err := w.class(ctx, "vm", half)
		if err != nil {
			return err
		}
		free, err := w.freeHost(ctx, here)
		if err != nil {
			return err
		}
		vm := func(name string, cells ...*cell) (*computev1alpha1.Machine, error) {
			if err := w.volume(ctx, name); err != nil {
				return nil, err
			}
			m := w.machine(name, cells, withVolume(name), ofClass(class))
			return m, w.central.Create(ctx, m)
		}
		for _, fault := range []struct {
			vm     string
			plugin sim.Plugin
			hosts  []*sim.Host
		}{
			{"no-volume-plugin", sim.VolumePlugin, []*sim.Host{free}},
			{"no-network-plugin", sim.NetworkPlugin, []*sim.Host{free}},
			{"no-plugin-everywhere", sim.VolumePlugin, here.Hosts()},
		} {
			if err := w.failsCheck(ctx, here, fault.plugin, true, fault.hosts...); err != nil {
				return err
			}
			m, err := vm(fault.vm, here)
			if err != nil {
				return err
			}
			if err := w.await(ctx, here.Name()+" gives the Machine "+m.Name+" back", func() error {
				if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
					return err
				}
				if m.Status.Epoch <= 1 {
					return errors.New(machineLine(m))
				}
				return nil
			}, w.in(here, "get machineinstances -o yaml")); err != nil {
				return err
			}
			if err := w.allow(ctx, m, w.cells...); err != nil {
				return err
			}
			if err := w.runsIn(ctx, m, there); err != nil {
				return fmt.Errorf("no healthy host of %s has room for %s:\n%w", here.Name(), m.Name, err)
			}
			if err := w.neverRanIn(ctx, m, here); err != nil {
				return err
			}
			if err := w.failsCheck(ctx, here, fault.plugin, false, fault.hosts...); err != nil {
				return err
			}
			if err := w.remove(ctx, m); err != nil {
				return err
			}
		}

		network := &networkingv1alpha1.NetworkAttachmentClass{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, network); err != nil {
			return err
		}
		for _, c := range w.cells {
			if err := w.failsCheck(ctx, c, sim.NetworkPlugin, true, c.Hosts()...); err != nil {
				return err
			}
			if err := w.await(ctx, c.Name()+" does not report the network plugin to central", func() error {
				cc := &computev1alpha1.ComputeCell{}
				if err := w.central.Get(ctx, client.ObjectKey{Name: c.Name()}, cc); err != nil {
					return err
				}
				for _, p := range cc.Status.NetworkProfiles {
					if slices.ContainsFunc(p.Plugins, func(p computev1alpha1.CellNetworkPlugin) bool { return p.Name == network.Spec.Plugin }) {
						return fmt.Errorf("it reports %s", network.Spec.Plugin)
					}
				}
				return nil
			}, w.inCentral("get computecell "+c.Name()+" -o yaml")); err != nil {
				return err
			}
		}
		m, err := vm("nowhere", w.cells...)
		if err != nil {
			return err
		}
		waits := func() error { return w.waitsForACell(ctx, copyName(m.Name, 1)) }
		look := w.inCentral("get machineinstances -o yaml")
		if err := w.await(ctx, m.Name+" waits in central, as no host of any cell is well", waits, look); err != nil {
			return err
		}
		if err := w.stays(ctx, 20*time.Second, m.Name+" goes to no cell", waits, look); err != nil {
			return err
		}
		if err := w.failsCheck(ctx, here, sim.NetworkPlugin, false, free); err != nil {
			return err
		}
		if err := w.startsIn(ctx, m, here, 1); err != nil {
			return fmt.Errorf("the host %s is well again:\n%w", free.Name(), err)
		}
		return w.fencedNothing(ctx)
	}, TwoCells, TwoHosts)

// pluginsRestart: a probe that meets a plugin as it starts closes no host.
var pluginsRestart = scenario("plugins-restart",
	"On every host of a cell the network plugin and the volume plugin restart again and again, and every other probe meets them as they start. New VMs look for a place there meanwhile. No host says that a plugin is not ready, the cell gives no VM back, and each starts at its first epoch.",
	func(ctx context.Context, w *world) error {
		here := w.cells[0]
		class, err := w.class(ctx, "vm", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: *quantity(512 << 20)})
		if err != nil {
			return err
		}
		plugins := []sim.Plugin{sim.NetworkPlugin, sim.VolumePlugin}
		for _, h := range here.Hosts() {
			for _, plugin := range plugins {
				if err := w.pluginReady(ctx, here, h, plugin, true); err != nil {
					return err
				}
			}
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		hosts, err := here.api.Watch(ctx, &runtimev1alpha1.HostList{})
		if err != nil {
			return err
		}
		defer hosts.Stop()
		closed := make(chan error, 1)
		go func() {
			for e := range hosts.ResultChan() {
				h, ok := e.Object.(*runtimev1alpha1.Host)
				if !ok {
					continue
				}
				for _, t := range []string{runtimev1alpha1.ConditionNetworkPluginsReady, runtimev1alpha1.ConditionVolumePluginsReady} {
					if !meta.IsStatusConditionTrue(h.Status.Conditions, t) {
						select {
						case closed <- fmt.Errorf("%s: %s", h.Name, condition(h.Status.Conditions, t)):
						default:
						}
					}
				}
			}
		}()
		for _, h := range here.Hosts() {
			for _, plugin := range plugins {
				w.atTheEnd(func(ctx context.Context) error { return h.KeepsRestarting(ctx, plugin, false) })
				if err := h.KeepsRestarting(ctx, plugin, true); err != nil {
					return err
				}
			}
		}
		// One a second, so that they come at every moment between two probes.
		var all []*computev1alpha1.Machine
		for i := range 6 {
			name := fmt.Sprintf("vm-%d", i)
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			m := w.machine(name, []*cell{here}, withVolume(name), ofClass(class))
			if err := w.central.Create(ctx, m); err != nil {
				return err
			}
			all = append(all, m)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
		for _, m := range all {
			if err := w.startsIn(ctx, m, here, 1); err != nil {
				return fmt.Errorf("%s gives no VM back for a plugin that restarts:\n%w", here.Name(), err)
			}
		}
		select {
		case why := <-closed:
			return w.unexpected("no host of "+here.Name()+" says that a plugin is not ready", why, 0, w.in(here, "get hosts -o yaml"))
		default:
		}
		return w.fencedNothing(ctx)
	}, TwoHosts)

// providerOutBriefly counts what a short outage costs: a VM that is about to start may go to
// another cell for it, and nothing that runs is touched.
var providerOutBriefly = scenario("provider-out-briefly",
	"The network's provider stops while new VMs are about to start, more of them are created while it is away, and then it is back. The VMs that ran go on as if nothing had happened, and the new ones start, some of them after a change of their cell.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		class, err := w.class(ctx, "vm", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: *quantity(512 << 20)})
		if err != nil {
			return err
		}
		network := &networkingv1alpha1.NetworkAttachmentClass{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, network); err != nil {
			return err
		}
		vm := func(name string, cells ...*cell) (*computev1alpha1.Machine, error) {
			return w.machine(name, cells, withVolume(name), ofClass(class)), w.volume(ctx, name)
		}
		var ran []*computev1alpha1.Machine
		for i, c := range w.cells {
			m, err := vm(fmt.Sprintf("runs-%d", i), c)
			if err != nil {
				return err
			}
			if err := w.create(ctx, m); err != nil {
				return err
			}
			ran = append(ran, m)
		}

		provider := w.env.Provider(network.Spec.Plugin)
		w.atTheEnd(func(ctx context.Context) error {
			if err := provider.Start(ctx); !errors.Is(err, sim.ErrExternal) {
				return err
			}
			return nil
		})
		var started []*computev1alpha1.Machine
		start := func(what string, n int) error {
			for i := range n {
				m, err := vm(fmt.Sprintf("%s-%d", what, i), w.cells...)
				if err != nil {
					return err
				}
				if err := w.central.Create(ctx, m); err != nil {
					return err
				}
				started = append(started, m)
			}
			return nil
		}
		if err := start("before", 3); err != nil {
			return err
		}
		if err := provider.Stop(ctx); err != nil {
			return err
		}
		if err := w.missing(ctx, network.Spec.Plugin); err != nil {
			return err
		}
		if err := start("during", 2); err != nil {
			return err
		}
		if err := w.stays(ctx, 10*time.Second, "what ran runs on", func() error {
			for _, m := range ran {
				c, h, err := w.cellOf(ctx, m)
				if err != nil {
					return err
				}
				if err := w.untouched(ctx, c, h, m); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if err := provider.Start(ctx); err != nil {
			return err
		}
		back := 0
		for _, m := range started {
			if err := w.runsIn(ctx, m, w.cells...); err != nil {
				return err
			}
			back += int((m.Status.Epoch - 1) / (runtimev1alpha1.DelegatedEpochs + 1))
		}
		note(ctx, "the cells gave %d of %d new VMs back", back, len(started))
		for _, m := range ran {
			c, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			if err := w.untouched(ctx, c, h, m); err != nil {
				return err
			}
		}
		return w.fencedNothing(ctx)
	}, TwoCells, TwoHosts, SimulatedProvider)

// runsIn waits until m runs in one of cells, at whatever epoch.
func (w *world) runsIn(ctx context.Context, m *computev1alpha1.Machine, cells ...*cell) error {
	return w.await(ctx, fmt.Sprintf("the Machine %s runs in one of %d cells", m.Name, len(cells)), func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Host == "" {
			return errors.New(machineLine(m))
		}
		in, _, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(cells, func(c *cell) bool { return c.Name() == in.Name() }) {
			return errors.New(machineLine(m))
		}
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"), w.inCentral("get machineinstances -o yaml"))
}

// waitsForACell checks that the instance name waits in central for a cell.
func (w *world) waitsForACell(ctx context.Context, name string) error {
	i := &runtimev1alpha1.MachineInstance{}
	if err := w.central.Get(ctx, w.key(name), i); err != nil {
		return err
	}
	if i.Spec.CellRef != nil || !meta.IsStatusConditionFalse(i.Status.Conditions, runtimev1alpha1.ConditionScheduled) {
		return errors.New(line(i))
	}
	return nil
}

// failsCheck has plugin fail its check on hosts of c, or pass it again, and waits until they
// say so.
func (w *world) failsCheck(ctx context.Context, c *cell, plugin sim.Plugin, fails bool, hosts ...*sim.Host) error {
	for _, h := range hosts {
		if fails {
			w.atTheEnd(func(ctx context.Context) error { return h.FailsCheck(ctx, plugin, false) })
		}
		if err := h.FailsCheck(ctx, plugin, fails); err != nil {
			return err
		}
	}
	for _, h := range hosts {
		if err := w.pluginReady(ctx, c, h, plugin, !fails); err != nil {
			return err
		}
	}
	return nil
}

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

// pluginReady waits until h says of its plugin whether that passes its check.
func (w *world) pluginReady(ctx context.Context, c *cell, h *sim.Host, plugin sim.Plugin, ready bool) error {
	return w.await(ctx, fmt.Sprintf("the host %s says of its %s plugins that they are ready: %t", h.Name(), plugin, ready), func() error {
		host := &runtimev1alpha1.Host{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
			return err
		}
		t := runtimev1alpha1.ConditionNetworkPluginsReady
		if plugin == sim.VolumePlugin {
			t = runtimev1alpha1.ConditionVolumePluginsReady
		}
		if meta.IsStatusConditionTrue(host.Status.Conditions, t) != ready {
			return errors.New(condition(host.Status.Conditions, t))
		}
		return nil
	}, w.in(c, "get host "+h.Name()+" -o yaml"))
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

// mostHandovers is how often the VM of no-cell-fits may change hands in its second minute.
// The first two rounds of all cells go at once, and then central backs off between them.
// It needs the timings of the deployed binaries: with the fast ones the longest backoff is
// 10 seconds, and nothing can be seen to grow.
const mostHandovers = 4

var noCellFits = scenario("no-cell-fits",
	"Every cell has room for a VM, but no host has the volume plugin that its disk needs, which central does not know. Each cell gives the VM back. Once every cell has done so, central waits before it asks them again, longer each time. The VM starts once a host has the plugin.",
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
		class, err := w.class(ctx, "vm", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: *quantity(512 << 20)})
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
		type handover struct {
			to string
			at time.Duration
		}
		had := map[int64]handover{} // by the epoch of the assignment
		const long = 2 * time.Minute
		for begin := time.Now(); time.Since(begin) < long; {
			all := &runtimev1alpha1.MachineInstanceList{}
			if err := w.central.List(ctx, all, client.InNamespace(w.ns)); err != nil {
				return err
			}
			for _, a := range all.Items {
				if _, ok := had[a.Spec.Epoch]; !ok && a.Spec.CellRef != nil {
					had[a.Spec.Epoch] = handover{a.Spec.CellRef.Name, time.Since(begin).Round(time.Second)}
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
		var order []string
		tried, late := map[string]bool{}, 0
		for _, epoch := range slices.Sorted(maps.Keys(had)) {
			h := had[epoch]
			order, tried[h.to] = append(order, fmt.Sprintf("%s after %s", h.to, h.at)), true
			if h.at >= long/2 {
				late++
			}
		}
		note(ctx, "within %s the VM changed hands %d times, %d of them in the second half: %s", long, len(had), late, strings.Join(order, ", "))
		if len(tried) < len(w.cells) {
			return w.unexpected("central tries every cell", fmt.Errorf("it tried %v", order), 0, w.inCentral("get machineinstances -o yaml"))
		}
		if late > mostHandovers {
			return w.unexpected(fmt.Sprintf("the VM changes hands at most %d times in the second minute", mostHandovers), fmt.Errorf("it did %d times: %v", late, order), 0, w.inCentral("get machineinstances -o yaml"))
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
	}, TwoCells, DefaultTimings)
