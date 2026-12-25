//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// The disk of these VMs is on their own host, and each run of a VM has one of its own. So
// what a scenario looks at is which disk a VM has: the one it had, or a new one, and that
// nobody keeps the old one. The storage provider is the simulated one, whatever the Fixture
// says.

var ephemeralDisk = scenario("ephemeral-disk",
	"A VM with a local ephemeral disk is powered off and on, and has its disk with all that was written to it. Then its process dies: the next run has a new disk, and the old one is gone. No disk is left of a deleted VM.",
	func(ctx context.Context, w *world) error {
		m, first, err := w.ephemeral(ctx, "vm", w.cells[0])
		if err != nil {
			return err
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOff); err != nil {
			return err
		}
		if err := w.await(ctx, "the VM is powered off, in its cell and as central shows it", func() error {
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			x, err := w.execution(ctx, first.cell, m)
			if err != nil {
				return err
			}
			if m.Status.State != computev1alpha1.MachineStateStopped || x.Status.State != runtimev1alpha1.InstanceStateStopped {
				return fmt.Errorf("%s; %s", machineLine(m), line(x))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml"), w.in(first.cell, "get machineinstances -o yaml")); err != nil {
			return err
		}
		if there, err := hasDisk(ctx, first.host, first.disk); err != nil {
			return err
		} else if !there {
			return w.unexpected("the disk of a VM that is powered off stays on its host "+first.host.Name(), errors.New("it is gone"), 0, w.in(first.cell, "get machineinstances,volumeattachments -o yaml"))
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOn); err != nil {
			return err
		}
		again, err := w.onDisk(ctx, m, "runs again after it was powered off and on", func(ephemeralRun) error { return nil })
		if err != nil {
			return err
		}
		if again.disk != first.disk || again.instance != first.instance {
			return w.unexpected("after it was powered off and on, the VM has the disk it had", fmt.Errorf("it had %s, and has %s", first, again), 0,
				w.in(first.cell, "get machineinstances,volumeattachments -o yaml"))
		}

		if err := first.host.EndMachine(ctx, m.UID); err != nil {
			return err
		}
		next, err := w.newDisk(ctx, m, first, "runs again after its process died")
		if err != nil {
			return err
		}
		if err := w.noDisk(ctx, first); err != nil {
			return err
		}
		if err := w.remove(ctx, m); err != nil {
			return err
		}
		return w.noDisk(ctx, next)
	}, Delegation)

var ephemeralDiskMoves = scenario("ephemeral-disk-moves",
	"A VM with a local ephemeral disk does not move live: an operator who asks for that is told why, and the VM runs on. When its host is drained, it moves offline, is stopped only once its new place is held, and has a new disk there. The old one is gone.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		stops, err := w.watchStops(ctx, c.api)
		if err != nil {
			return err
		}
		m, first, err := w.ephemeral(ctx, "vm", c)
		if err != nil {
			return err
		}
		if err := w.migrate(ctx, m, computev1alpha1.MigrationModeLive); err != nil {
			return err
		}
		const why = "Live was asked for, but "
		if err := w.await(ctx, "the Machine says that it does not move live because of its disk (Migration is Blocked)", func() error {
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			b := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration)
			if b == nil || b.Reason != computev1alpha1.ReasonBlocked || !strings.HasPrefix(b.Message, why) || !strings.Contains(b.Message, "volume attachment") {
				return errors.New(condition(m.Status.Conditions, computev1alpha1.ConditionMigration))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml"), w.inCentral("get volumeattachments -o yaml")); err != nil {
			return err
		}
		if now, err := w.onDisk(ctx, m, "runs on", func(ephemeralRun) error { return stops.of(first.instance) }); err != nil {
			return err
		} else if now.disk != first.disk {
			return w.unexpected("the VM runs on with its disk, as it did not move", fmt.Errorf("it had %s, and has %s", first, now), 0)
		}
		if err := w.central.Patch(ctx, m, client.RawPatch(mergePatch, fmt.Appendf(nil, `{"metadata":{"annotations":{%q:null,%q:null}}}`,
			computev1alpha1.AnnotationMigrate, computev1alpha1.AnnotationMigrateMode))); err != nil {
			return err
		}

		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, first.host, false) })
		if err := w.setDrain(ctx, c, first.host, true); err != nil {
			return err
		}
		if err := w.leftForAPlace(ctx, c, m, first.host, stops); err != nil {
			return fmt.Errorf("the host %s is drained:\n%w", first.host.Name(), err)
		}
		if _, err := w.newDisk(ctx, m, first, "runs on another host after the drain"); err != nil {
			return err
		}
		if err := w.noDisk(ctx, first); err != nil {
			return err
		}
		return w.leftEmpty(ctx, c, first.host)
	}, TwoHosts, Delegation)

var ephemeralDiskNoRoom = scenario("ephemeral-disk-no-room",
	"The host that the cell chooses for a VM has no room for the VM's local ephemeral disk, which the cell cannot know. The host gives the VM back to its cell with all that it had for it, and the VM runs on the next one, at the same epoch. Once there is room, the host takes VMs again.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		_, first, err := w.ephemeral(ctx, "first", c)
		if err != nil {
			return err
		}
		// A cell fills its hosts one by one, so the next VM comes here too.
		full := first.host
		w.atTheEnd(func(ctx context.Context) error { return full.FullOfDisks(ctx, false) })
		if err := full.FullOfDisks(ctx, true); err != nil {
			return err
		}
		_, second, err := w.ephemeral(ctx, "second", c)
		if err != nil {
			return fmt.Errorf("the host %s has no room for another disk:\n%w", full.Name(), err)
		}
		if second.host.Name() == full.Name() {
			return w.unexpected("the VM second runs on another host than "+full.Name()+", which has no room for its disk", errors.New(second.String()), 0)
		}
		x := &runtimev1alpha1.MachineInstance{}
		if err := c.api.Get(ctx, w.key(second.instance), x); err != nil {
			return err
		}
		if rejected := x.Annotations[runtimev1alpha1.AnnotationRejectedHosts]; rejected != full.Name() {
			return w.unexpected("the cell first chose the host "+full.Name()+" for the VM second, which gave it back", fmt.Errorf("hosts that gave it back: %q", rejected), 0,
				w.in(c, "get machineinstance "+x.Name+" -o yaml"))
		}
		record := &runtimev1alpha1.HostAllocation{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: full.Name()}, record); err != nil {
			return err
		}
		if slices.ContainsFunc(record.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.Instance.Namespace == w.ns && e.Instance.Name == x.Name
		}) {
			return w.unexpected("nothing is reserved on "+full.Name()+" for the VM second", errors.New("the HostAllocation still has its entry"), 0, w.in(c, "get hostallocation "+full.Name()+" -o yaml"))
		}
		if disks, err := full.EphemeralDisks(ctx); err != nil {
			return err
		} else if !slices.Equal(disks, []sim.EphemeralDisk{first.disk}) {
			return w.unexpected("the host "+full.Name()+" has the disk of the VM first, and no other", fmt.Errorf("it has %+v", disks), 0)
		}

		if err := full.FullOfDisks(ctx, false); err != nil {
			return err
		}
		_, third, err := w.ephemeral(ctx, "third", c)
		if err != nil {
			return err
		}
		if third.host.Name() != full.Name() {
			return w.unexpected("the host "+full.Name()+" takes the VM third, as it has room again", errors.New(third.String()), 0, w.in(c, "get hosts,hostallocations -o yaml"))
		}
		return nil
	}, TwoHosts, Delegation)

var ephemeralDiskCellFull = scenario("ephemeral-disk-cell-full",
	"No host of a cell has room for a VM's local ephemeral disk, which neither the cell nor central can know. Every host refuses the disk, so the cell gives the VM back to central, and it starts in another cell, without a Fence. Nothing of it stays behind.",
	func(ctx context.Context, w *world) error {
		here, there := w.cells[0], w.cells[1]
		for _, h := range here.Hosts() {
			w.atTheEnd(func(ctx context.Context) error { return h.FullOfDisks(ctx, false) })
			if err := h.FullOfDisks(ctx, true); err != nil {
				return err
			}
		}
		givenBack, err := w.on(ctx, here.api, &runtimev1alpha1.MachineInstanceList{}, here.Name()+" gives the VM back, as none of its hosts has room for the disk",
			func(o client.Object) bool {
				i, ok := o.(*runtimev1alpha1.MachineInstance)
				return ok && i.Namespace == w.ns && i.Status.Execution != nil && i.Status.Execution.GivenBack()
			}, func(client.Object) error { return nil })
		if err != nil {
			return err
		}
		m, err := w.createEphemeral(ctx, "vm", here)
		if err != nil {
			return err
		}
		if err := givenBack(); err != nil {
			return err
		}
		if err := w.allow(ctx, m, w.cells...); err != nil {
			return err
		}
		r, err := w.onDisk(ctx, m, "runs in another cell after "+here.Name()+" gave it back", func(ephemeralRun) error { return nil })
		if err != nil {
			return err
		}
		if r.cell != there {
			return w.unexpected("the VM runs in "+there.Name(), errors.New(r.String()), 0, w.inCentral("get machineinstances -o yaml"))
		}
		if err := w.neverRanIn(ctx, m, here); err != nil {
			return err
		}
		if err := w.await(ctx, "nothing of the VM is left in "+here.Name(), func() error { return w.nothingLeftIn(ctx, here) },
			w.in(here, "get machineinstances,volumeattachments,networkattachments,hostallocations -o yaml")); err != nil {
			return err
		}
		return w.fencedNothing(ctx)
	}, TwoCells, Delegation)

var ephemeralDiskHostLost = withLoss("ephemeral-disk-host-lost",
	"The host of a VM with a local ephemeral disk is lost, and its disk with it. The VM runs on another host with a new disk, though nobody can say what became of the old one: that is on the lost host only, and goes when the host is back.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		m, first, err := w.ephemeral(ctx, "vm", c)
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, first.host) })
		if err := first.host.Kill(ctx); err != nil {
			return err
		}
		next, err := w.newDisk(ctx, m, first, "runs on another host after "+first.host.Name()+" was lost")
		if err != nil {
			return err
		}
		if next.host.Name() == first.host.Name() {
			return w.unexpected("the VM runs on another host than the lost "+first.host.Name(), errors.New(next.String()), 0, w.in(c, "get machineinstances,fences -o yaml"))
		}
		if there, err := hasDisk(ctx, first.host, first.disk); err != nil {
			return err
		} else if !there {
			return w.unexpected("the VM on the lost host "+first.host.Name()+" has its disk until the host is back, as nobody reaches it there", errors.New("the disk is gone"), 0)
		}
		if err := w.returnHost(ctx, c, first.host); err != nil {
			return err
		}
		if err := w.noDisk(ctx, first); err != nil {
			return fmt.Errorf("the host %s is back:\n%w", first.host.Name(), err)
		}
		return w.keepsDisk(ctx, m, next)
	}, TwoHosts, Delegation)

var ephemeralDiskCellLost = withLoss("ephemeral-disk-cell-lost",
	"The cell of a VM with a local ephemeral disk is lost, and an operator confirms that nothing of it runs. The VM runs in another cell with a new disk. The old one goes when the lost cell is back.",
	func(ctx context.Context, w *world) error {
		m, first, err := w.ephemeral(ctx, "vm", w.cells[0])
		if err != nil {
			return err
		}
		if err := w.allow(ctx, m, w.cells...); err != nil {
			return err
		}
		c := first.cell
		w.atTheEnd(func(ctx context.Context) error { return w.readmit(ctx, c) })
		if err := c.Disconnect(ctx); err != nil {
			return err
		}
		if err := w.confirm(ctx, c); err != nil {
			return err
		}
		next, err := w.newDisk(ctx, m, first, "runs in another cell after "+c.Name()+" was lost")
		if err != nil {
			return err
		}
		if next.cell == c {
			return w.unexpected("the VM runs in another cell than the lost "+c.Name(), errors.New(next.String()), 0, w.inCentral("get machineinstances,fences -o yaml"))
		}
		if err := w.readmit(ctx, c); err != nil {
			return err
		}
		if err := w.noDisk(ctx, first); err != nil {
			return fmt.Errorf("the cell %s is back:\n%w", c.Name(), err)
		}
		return w.keepsDisk(ctx, m, next)
	}, TwoCells, Delegation)

// ephemeralRun is a VM that runs, and its local ephemeral disk.
type ephemeralRun struct {
	cell *cell
	host *sim.Host
	// instance is the name of the execution.
	instance string
	disk     sim.EphemeralDisk
}

func (r ephemeralRun) String() string {
	return fmt.Sprintf("%s on %s with the disk %s", r.instance, r.host.Name(), r.disk.Path)
}

// ephemeral starts a Machine in the cell c, which moves and recovers it by itself, with a
// local ephemeral disk as its only one. It waits until the VM runs.
func (w *world) ephemeral(ctx context.Context, name string, c *cell) (*computev1alpha1.Machine, ephemeralRun, error) {
	m, err := w.createEphemeral(ctx, name, c)
	if err != nil {
		return nil, ephemeralRun{}, err
	}
	r, err := w.onDisk(ctx, m, "runs", func(ephemeralRun) error { return nil })
	return m, r, err
}

// createEphemeral is ephemeral without the wait.
func (w *world) createEphemeral(ctx context.Context, name string, c *cell) (*computev1alpha1.Machine, error) {
	if err := w.delegation(ctx); err != nil {
		return nil, err
	}
	class := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: w.ns + "-" + name},
		Spec: computev1alpha1.MachineClassSpec{Resources: smallVM, Recovery: &computev1alpha1.MachineClassRecovery{Delegated: true}}}
	if err := w.central.Create(ctx, class); err != nil {
		return nil, err
	}
	w.classes, w.volumeClass = append(w.classes, class), sim.LocalEphemeralVolumeClass
	if err := w.volume(ctx, name); err != nil {
		return nil, err
	}
	m := w.machine(name, []*cell{c}, withVolume(name), ofClass(class.Name))
	return m, w.central.Create(ctx, m)
}

// nothingLeftIn: c has no execution and no grant of the scenario's, holds no room for one,
// and has no local ephemeral disk.
func (w *world) nothingLeftIn(ctx context.Context, c *cell) error {
	var left []error
	for _, l := range []client.ObjectList{&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}} {
		if err := c.api.List(ctx, l, client.InNamespace(w.ns)); err != nil {
			return err
		}
		if n := meta.LenList(l); n > 0 {
			left = append(left, fmt.Errorf("a %T of %d", l, n))
		}
	}
	records := &runtimev1alpha1.HostAllocationList{}
	if err := c.api.List(ctx, records); err != nil {
		return err
	}
	for _, r := range records.Items {
		for _, e := range r.Spec.Entries {
			if e.Instance.Namespace == w.ns {
				left = append(left, fmt.Errorf("the HostAllocation %s still holds room for %s", r.Name, e.Instance.Name))
			}
		}
	}
	for _, h := range c.Hosts() {
		disks, err := h.EphemeralDisks(ctx)
		if err != nil {
			return err
		}
		if len(disks) > 0 {
			left = append(left, fmt.Errorf("the host %s has the disks %+v", h.Name(), disks))
		}
	}
	return errors.Join(left...)
}

// onDisk waits until the VM of m runs as check wants it, and has exactly the disk that its
// host has for it. what says what is expected of it.
func (w *world) onDisk(ctx context.Context, m *computev1alpha1.Machine, what string, check func(ephemeralRun) error) (ephemeralRun, error) {
	var r ephemeralRun
	look := []string{w.inCentral("get machines,machineinstances,volumeattachments -o yaml")}
	for _, c := range w.cells {
		look = append(look, w.in(c, "get machineinstances,volumeattachments -o yaml"))
	}
	err := w.await(ctx, "the VM of "+m.Name+" "+what+", and has a local ephemeral disk", func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Host == "" {
			return errors.New(machineLine(m))
		}
		c, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		if !running(x) || x.Status.Host != h.Name() {
			return fmt.Errorf("%s; %s", machineLine(m), line(x))
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := c.api.Get(ctx, w.key(x.Name+"."+volumeName), va); err != nil {
			return err
		}
		id := va.BackendAttachmentID()
		devices, err := h.Devices(ctx)
		if err != nil {
			return err
		}
		disks, err := h.EphemeralDisks(ctx)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(disks, func(d sim.EphemeralDisk) bool { return d.Attachment == id })
		if i < 0 || !slices.Contains(devices, id) {
			return fmt.Errorf("%s: its attachment is %s; the host has the disks %+v, and the VMs there have the devices %v", line(x), id, disks, devices)
		}
		r = ephemeralRun{cell: c, host: h, instance: x.Name, disk: disks[i]}
		return check(r)
	}, look...)
	return r, err
}

// newDisk waits until m has another run than old, and checks that it has another disk.
func (w *world) newDisk(ctx context.Context, m *computev1alpha1.Machine, old ephemeralRun, what string) (ephemeralRun, error) {
	r, err := w.onDisk(ctx, m, what, func(r ephemeralRun) error {
		if r.instance == old.instance {
			return fmt.Errorf("it is still %s", r)
		}
		return nil
	})
	if err != nil {
		return r, err
	}
	if r.disk == old.disk || r.disk.Path == old.disk.Path {
		return r, w.unexpected("each run of a VM has a new local ephemeral disk", fmt.Errorf("the VM was %s, and is %s", old, r), 0)
	}
	return r, nil
}

// keepsDisk checks that nothing happened to the run r of m.
func (w *world) keepsDisk(ctx context.Context, m *computev1alpha1.Machine, r ephemeralRun) error {
	now, err := w.onDisk(ctx, m, "runs on", func(ephemeralRun) error { return nil })
	if err != nil {
		return err
	}
	if now.instance != r.instance || now.disk != r.disk {
		return w.unexpected("the VM of "+m.Name+" runs on with its disk", fmt.Errorf("it was %s, and is %s", r, now), 0)
	}
	return nil
}

// noDisk waits until the disk of r is gone from its host.
func (w *world) noDisk(ctx context.Context, r ephemeralRun) error {
	return w.await(ctx, fmt.Sprintf("the disk %s of %s is gone from %s", r.disk.Path, r.instance, r.host.Name()), func() error {
		there, err := hasDisk(ctx, r.host, r.disk)
		if err == nil && there {
			err = errors.New("the host still has it")
		}
		return err
	}, w.in(r.cell, "get machineinstances,volumeattachments -o yaml"), w.in(r.cell, "get host "+r.host.Name()+" -o yaml"))
}

func hasDisk(ctx context.Context, h *sim.Host, d sim.EphemeralDisk) (bool, error) {
	disks, err := h.EphemeralDisks(ctx)
	return slices.Contains(disks, d), err
}
