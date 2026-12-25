//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/pkg/sim"
)

var hostReboot = withLoss("host-reboot",
	"A host reboots with VMs on it, and its volume plugin knows nothing of them any more. Each VM's disk is blocked for what ran before the reboot, and only then the VM starts afresh from it: on the same host, on another one, or another VM gets the disk. One that was off during the reboot starts when it is powered on. Nobody has to help, nothing is fenced, and the VMs of other hosts run on.",
	func(ctx context.Context, w *world) error {
		small, err := w.class(ctx, "small", smallVM)
		if err != nil {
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
		// A big one on each host, as two do not fit on one, and a small one beside one of them.
		on := map[string][]*computev1alpha1.Machine{}
		var rebooted *sim.Host
		grants, err := w.grants(ctx, c)
		if err != nil {
			return err
		}
		for i := range len(c.Hosts()) + 1 {
			disk := fmt.Sprintf("disk-%d", i)
			if err := w.volume(ctx, disk); err != nil {
				return err
			}
			class := big
			if i == len(c.Hosts()) {
				class = small
			}
			m := w.machine(fmt.Sprintf("vm-%d", i), []*cell{c}, withVolume(disk), ofClass(class))
			if err := w.create(ctx, m); err != nil {
				return err
			}
			_, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			if on[h.Name()] = append(on[h.Name()], m); len(on[h.Name()]) > 1 {
				rebooted = h
			}
		}
		if len(on) != len(c.Hosts()) || rebooted == nil {
			return w.unexpected("one Machine on each host, and two on one of them", fmt.Errorf("they are on %d of %d hosts", len(on), len(c.Hosts())), 0, w.in(c, "get machineinstances -o wide"))
		}
		disk := func(m *computev1alpha1.Machine) string { return "disk-" + strings.TrimPrefix(m.Name, "vm-") }

		if err := rebooted.Reboot(ctx); err != nil {
			return err
		}
		for _, m := range on[rebooted.Name()] {
			if err := w.runsAt(ctx, m, 2); err != nil {
				return fmt.Errorf("after the host %s rebooted:\n%w", rebooted.Name(), err)
			}
			if err := w.holds(ctx, m, disk(m), 2); err != nil {
				return err
			}
			if err := w.blockedFirst(ctx, grants, m, 1, true, 1); err != nil {
				return err
			}
		}
		m := on[rebooted.Name()][0]
		if m.Status.Host != rebooted.Name() {
			return w.unexpected("the Machine "+m.Name+" is on "+rebooted.Name()+" again, as it fits on no other host", errors.New(machineLine(m)), 0)
		}
		// Since the reboot, nothing asked the host for a VM of before it.
		runs, err := rebooted.Runs(ctx)
		if err != nil {
			return err
		}
		if slices.ContainsFunc(runs, func(r sim.Run) bool { return r.Epoch == w.nth(m, 1) }) { // each has the same range
			return w.unexpected("the rebooted host "+rebooted.Name()+" starts no VM of before its reboot", fmt.Errorf("its runtime was asked to run %+v", runs), 0)
		}
		for host, machines := range on {
			if host == rebooted.Name() {
				continue
			}
			for _, m := range machines {
				if err := w.runsAt(ctx, m, 1); err != nil {
					return fmt.Errorf("the host %s did not reboot:\n%w", host, err)
				}
			}
		}

		// The host reboots again, and takes no Machine this time: the other hosts have room now.
		for host, machines := range on {
			if host != rebooted.Name() {
				if err := w.remove(ctx, machines...); err != nil {
					return err
				}
			}
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, rebooted, false) })
		if err := rebooted.Reboot(ctx); err != nil {
			return err
		}
		if err := w.setDrain(ctx, c, rebooted, true); err != nil {
			return err
		}
		if err := w.await(ctx, "the Machine "+m.Name+" runs on another host than "+rebooted.Name()+", which rebooted and is drained", func() error {
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			if s := m.Status; s.State != computev1alpha1.MachineStateRunning || w.count(m) < 3 || s.Host == "" || s.Host == rebooted.Name() {
				return errors.New(machineLine(m))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml")); err != nil {
			return err
		}
		if err := w.blockedFirst(ctx, grants, m, 2, true, 2); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, w.count(m)); err != nil {
			return err
		}
		if err := w.undrain(ctx, c, rebooted); err != nil {
			return err
		}

		// The Machine is deleted while its host reboots, and another one gets its disk. The
		// host is paused before, so that it lets go of nothing in its old boot.
		_, last, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		if err := last.Pause(ctx); err != nil {
			return err
		}
		if err := w.central.Delete(ctx, m); err != nil {
			return err
		}
		if err := last.Reboot(ctx); err != nil {
			return err
		}
		heir := w.machine("heir", []*cell{c}, withVolume(disk(m)), ofClass(small))
		if err := w.create(ctx, heir); err != nil {
			return fmt.Errorf("the Machine %s, whose disk it gets, was deleted while the host %s rebooted:\n%w", m.Name, last.Name(), err)
		}
		if err := w.blockedFirst(ctx, grants, m, w.count(m), false, 3); err != nil {
			return err
		}
		if err := w.remove(ctx, m); err != nil {
			return err
		}

		// A Machine is off while its host reboots. Powered on, it starts like any other: at
		// once after the reboot, or once the host is in service again. Until then it stays
		// Stopped, as it is to be off.
		for n := int64(1); n <= 2; n++ {
			if err := w.power(ctx, heir, computev1alpha1.PowerOff); err != nil {
				return err
			}
			if err := w.isAt(ctx, heir, computev1alpha1.MachineStateStopped, n); err != nil {
				return err
			}
			_, last, err = w.cellOf(ctx, heir)
			if err != nil {
				return err
			}
			if err := last.Reboot(ctx); err != nil {
				return err
			}
			if n == 2 {
				if err := w.await(ctx, "the host "+last.Name()+" works under another generation than the one before its reboot", func() error {
					inst, host := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.Host{}
					if err := errors.Join(c.api.Get(ctx, w.key(w.run(heir, n)), inst), c.api.Get(ctx, client.ObjectKey{Name: last.Name()}, host)); err != nil {
						return err
					}
					if g := host.Status.HostGeneration; g == nil || inst.Spec.HostRef == nil || g.Name == inst.Spec.HostRef.Generation {
						return fmt.Errorf("the Host says %+v, and the instance is bound to %+v", g, inst.Spec.HostRef)
					}
					return nil
				}, w.in(c, "get host "+last.Name()+" -o yaml")); err != nil {
					return err
				}
				if err := w.inService(ctx, c, last); err != nil {
					return err
				}
				if err := w.isAt(ctx, heir, computev1alpha1.MachineStateStopped, n); err != nil {
					return fmt.Errorf("it is off, and its host %s rebooted:\n%w", last.Name(), err)
				}
			}
			if err := w.power(ctx, heir, computev1alpha1.PowerOn); err != nil {
				return err
			}
			if err := w.runsAt(ctx, heir, n+1); err != nil {
				return fmt.Errorf("it was off while the host %s rebooted, and was powered on then:\n%w", last.Name(), err)
			}
			if err := w.blockedFirst(ctx, grants, heir, n, true, int(n)+3); err != nil {
				return err
			}
		}
		return nil
	}, TwoHosts)

var sourceReboots = withLoss("source-reboots",
	"A host reboots while a VM is about to leave it live: before the host is told to send the guest, and just after. Once a drain moves the VM inside its cell, and once an operator moves it to another cell. The guest is lost with the old boot, and nobody waits for it: the VM starts afresh from its disk by itself, only after the disk was blocked for the old boot. Nothing stays where the guest was to go. Nothing is fenced, but where the host was told to send the guest to another cell and cannot say any more whether it did: there central has the backend of the disk decide, by one Fence.",
	func(ctx context.Context, w *world) error {
		writers := w.watchWriters(ctx)
		for _, to := range w.cells[:2] {
			for _, told := range []bool{false, true} {
				if err := w.sourceReboots(ctx, to, told); err != nil {
					return fmt.Errorf("the VM was to go to a host of %s, whose old one was told so (%t):\n%w", to.Name(), told, err)
				}
			}
		}
		return writers()
	}, TwoCells, TwoHosts, LiveNetwork)

// sourceReboots begins to move a new Machine live from the first cell to the cell to, by a
// drain if that is the same one, and reboots its host before it sent the guest. told: it was
// told to by then.
func (w *world) sourceReboots(ctx context.Context, to *cell, told bool) error {
	c := w.cells[0]
	m := w.machine(fmt.Sprintf("to-%s-%t", to.Name(), told), w.cells[:1])
	grants, err := w.grants(ctx, c)
	if err != nil {
		return err
	}
	if err := w.create(ctx, m); err != nil {
		return err
	}
	if err := w.liveNetwork(ctx); err != nil {
		return err
	}
	_, from, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	old, target, prepared := w.run(m, 1), w.run(m, 2), w.afterRange(m, true)
	if to != c {
		target = copyName(m.Name, prepared+1)
	}

	// Either the other host keeps to itself where it receives the guest, or the old one
	// ends just before it sends it.
	answers := func(ctx context.Context, lost int) error {
		var errs []error
		for _, h := range to.Hosts() {
			if h.Name() != from.Name() {
				errs = append(errs, h.LoseAnswers(ctx, "PrepareMigration", lost))
			}
		}
		return errors.Join(errs...)
	}
	if told {
		err = from.CrashAt(ctx, sim.CrashBeforeCall)
	} else {
		w.atTheEnd(func(ctx context.Context) error { return answers(ctx, 0) })
		err = answers(ctx, 1000)
	}
	if errors.Is(err, sim.ErrExternal) {
		leaveOut(ctx, "not checked: the reboot of a host that a VM leaves live, as the machine runtime is not simulated")
		return nil
	} else if err != nil {
		return err
	}
	if err := w.leaves(ctx, m, from, to); err != nil {
		return err
	}
	look := w.lookBetween(c, to)
	if err := w.toReceive(ctx, to, target); err != nil {
		return err
	}
	if told {
		if err := w.await(ctx, "the host "+from.Name()+" is told where to send the guest of "+old, func() error {
			x := &runtimev1alpha1.MachineInstance{}
			if err := c.api.Get(ctx, w.key(old), x); err != nil {
				return err
			}
			if x.Spec.Migration == nil || x.Spec.Migration.TargetEndpoint == "" {
				return errors.New(line(x))
			}
			return nil
		}, look...); err != nil {
			return err
		}
	}
	if err := from.Reboot(ctx); err != nil {
		return err
	}
	begun := time.Now()
	if !told {
		if err := answers(ctx, 0); err != nil {
			return err
		}
	}

	now, err := w.runsAfresh(ctx, m, from, to, old)
	if err != nil {
		return fmt.Errorf("its host %s rebooted:\n%w", from.Name(), err)
	}
	note(ctx, "%s: the VM ran again as %s %.0f s after the reboot", m.Name, now.Name, time.Since(begun).Seconds())
	if to != c && told { // its journal says that it was about to, and its runtime forgot the VM
		if err := w.decidedOnce(ctx, m, prepared); err != nil {
			return err
		}
	}
	if err := w.blockedFirst(ctx, grants, m, 1, to == c, 1); err != nil {
		return err
	}
	return w.endsMove(ctx, m, from, to, now.Name, old, target)
}

var sourceEnds = scenario("source-ends",
	"A VM's process dies in the middle of its live move, on a host that works: once while its guest is being sent, and once when the guest has arrived and the host never learns that, so that nobody can say where it is. Once a drain moves the VM inside its cell, and once an operator moves it to another cell. Nobody waits for the lost word: the VM starts afresh from its disk by itself, only after the host let go of it. Nobody says that the move succeeded, and nothing stays where the guest was to go. Nothing is fenced, but where nobody can say which of two cells has the VM: there central has the backend of the disk decide, by one Fence that leaves the host and its other VMs alone.",
	func(ctx context.Context, w *world) error {
		writers := w.watchWriters(ctx)
		for _, to := range w.cells[:2] {
			for _, how := range []sim.Transfers{sim.TransfersGoOn, sim.TransfersUnanswered} {
				if err := w.sourceEnds(ctx, to, how); err != nil {
					return fmt.Errorf("the VM was on its way to a host of %s, and its transfer went %q:\n%w", to.Name(), how, err)
				}
			}
		}
		return writers()
	}, TwoCells, TwoHosts, LiveNetwork)

// sourceEnds begins to move a new Machine live from the first cell to the cell to, by a
// drain if that is the same one, and ends its VM while the transfer, which goes as how says,
// is under way for its host.
func (w *world) sourceEnds(ctx context.Context, to *cell, how sim.Transfers) error {
	c := w.cells[0]
	m := w.machine(fmt.Sprintf("%s-%s", how, to.Name()), w.cells[:1])
	grants, err := w.grants(ctx, c)
	if err != nil {
		return err
	}
	if err := w.create(ctx, m); err != nil {
		return err
	}
	if err := w.liveNetwork(ctx); err != nil {
		return err
	}
	_, from, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	old, target, prepared := w.run(m, 1), w.run(m, 2), w.afterRange(m, true)
	var beside *computev1alpha1.Machine
	if to != c {
		target = copyName(m.Name, prepared+1)
		if beside, err = w.beside(ctx, c, from, m.Name); err != nil {
			return err
		}
	}
	if err := from.Transfers(ctx, how); errors.Is(err, sim.ErrExternal) {
		leaveOut(ctx, "not checked: the end of a VM in the middle of its live move, as the machine runtime is not simulated")
		return nil
	} else if err != nil {
		return err
	}
	w.atTheEnd(func(ctx context.Context) error { return from.Transfers(ctx, sim.TransfersEnd) })
	if err := w.leaves(ctx, m, from, to); err != nil {
		return err
	}
	if err := w.await(ctx, "the host "+from.Name()+" says that it sends the guest of "+old, func() error {
		x := &runtimev1alpha1.MachineInstance{}
		if err := c.api.Get(ctx, w.key(old), x); err != nil {
			return err
		}
		if x.Status.Migration == nil || x.Status.Migration.Phase != runtimev1alpha1.InstanceMigrationRunning {
			return fmt.Errorf("%s, and its migration is %+v", line(x), x.Status.Migration)
		}
		return nil
	}, w.lookBetween(c, to)...); err != nil {
		return err
	}
	if err := from.EndMachine(ctx, m.UID); err != nil {
		return err
	}
	begun := time.Now()

	now, err := w.runsAfresh(ctx, m, from, to, old)
	if err != nil {
		return fmt.Errorf("it ended on %s:\n%w", from.Name(), err)
	}
	note(ctx, "%s: the VM ran again as %s %.0f s after it ended", m.Name, now.Name, time.Since(begun).Seconds())
	if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration); c != nil && c.Reason == computev1alpha1.ReasonSucceeded {
		return w.unexpected("nobody says that the live move succeeded, as the guest's memory is lost", errors.New(c.Message), 0, w.inCentral("get machine "+m.Name+" -o yaml"))
	}
	if to != c && how == sim.TransfersUnanswered {
		if err := w.decidedOnce(ctx, m, prepared); err != nil {
			return err
		}
	}
	if beside != nil {
		if err := w.runsAt(ctx, beside, 1); err != nil {
			return fmt.Errorf("another VM ended on %s, not this Machine's:\n%w", from.Name(), err)
		}
		if beside.Status.Host != from.Name() {
			return w.unexpected("the Machine "+beside.Name+" is still on "+from.Name(), errors.New(machineLine(beside)), 0)
		}
		if err := w.remove(ctx, beside); err != nil {
			return err
		}
	}
	if _, err := w.wentFirst(ctx, grants, m, 1, to == c, "a word of its host that settles it", func(said *corev1alpha1.ReleaseStatement) bool {
		return said.GetSettled() || said.GetOutcome() == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	}); err != nil {
		return err
	}
	if err := from.Transfers(ctx, sim.TransfersEnd); err != nil {
		return err
	}
	return w.endsMove(ctx, m, from, to, now.Name, old, target)
}

// beside makes Machines in c, named after name, until one runs on its host h, returns that
// and removes the others.
func (w *world) beside(ctx context.Context, c *cell, h *sim.Host, name string) (*computev1alpha1.Machine, error) {
	var others []*computev1alpha1.Machine
	for i := range len(c.Hosts()) + 1 {
		m := w.machine(fmt.Sprintf("%s-beside-%d", name, i), []*cell{c})
		if err := w.create(ctx, m); err != nil {
			return nil, err
		}
		if m.Status.Host == h.Name() {
			return m, w.remove(ctx, others...)
		}
		others = append(others, m)
	}
	return nil, w.unexpected("another Machine is on the host "+h.Name(), errors.New("there is none"), 0, w.in(c, "get hostallocations -o yaml"))
}

// decidedOnce checks that central had the backend of m's first disk decide who has m, as
// nobody else could say it: by one Fence, up to the epoch prepared for the cell that m was
// to go to. It is Complete, is about that disk alone and names no address of a host.
// notCutOff looks for any other.
func (w *world) decidedOnce(ctx context.Context, m *computev1alpha1.Machine, prepared int64) error {
	disk, f := &storagev1alpha1.Volume{}, &runtimev1alpha1.Fence{}
	if err := w.central.Get(ctx, w.key(m.Spec.Volumes[0].VolumeRef.Name), disk); err != nil {
		return err
	}
	name := copyName(m.Name, prepared)
	want, look := "central had the backend of the disk "+disk.Name+" decide who has the Machine "+m.Name+", by the Fence "+name+" of that disk alone", w.inCentral("get fences -o yaml")
	if err := w.central.Get(ctx, w.key(name), f); err != nil {
		return w.unexpected(want, err, 0, look)
	}
	if v := f.Spec.Volumes; !meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete) || f.Spec.MachineRef.UID != m.UID || f.Spec.Epoch != prepared || f.Spec.Reason != runtimev1alpha1.FenceReasonReleaseUnsure ||
		len(v) != 1 || v[0].VolumeUID != disk.UID || f.Spec.Network != nil || len(f.Spec.HostAddresses) > 0 {
		return w.unexpected(want, fmt.Errorf("%s: its spec is %+v, and its status %+v", line(f), f.Spec, f.Status), 0, look)
	}
	w.books.mu.Lock()
	defer w.books.mu.Unlock()
	w.books.decided[f.UID] = true
	return nil
}

// isDecision reports whether decidedOnce found f.
func (b *books) isDecision(f *runtimev1alpha1.Fence) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.decided[f.UID]
}

// leaves begins to move m live from the host from of the first cell to the cell to, by a
// drain if that is the same one, or else as an operator does.
func (w *world) leaves(ctx context.Context, m *computev1alpha1.Machine, from *sim.Host, to *cell) error {
	if c := w.cells[0]; to == c {
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		return w.setDrain(ctx, c, from, true)
	}
	if err := w.allow(ctx, m, to); err != nil {
		return err
	}
	return w.migrate(ctx, m, computev1alpha1.MigrationModeLive)
}

// runsAfresh waits until m, whose execution old ended while it was to leave the host from
// for the cell to, runs again as another one, and no move of it is under way. What central
// shows has to be of that run: Running alone may be the last word of the old one.
func (w *world) runsAfresh(ctx context.Context, m *computev1alpha1.Machine, from *sim.Host, to *cell, old string) (now *runtimev1alpha1.MachineInstance, err error) {
	err = w.await(ctx, "the VM of "+m.Name+" runs again, and no move of it is under way", func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		said := fmt.Errorf("%s; %s; %s", machineLine(m), condition(m.Status.Conditions, computev1alpha1.ConditionMigration), condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
		if m.Status.State != computev1alpha1.MachineStateRunning || computev1alpha1.MigrationActive(m.Status.Migration) {
			return said
		}
		in, _, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		if now, err = w.execution(ctx, in, m); err != nil {
			return err
		}
		if now.Name == old || !running(now) || !now.DeletionTimestamp.IsZero() || now.Spec.HostRef == nil || to == w.cells[0] && now.Spec.HostRef.Name == from.Name() {
			return fmt.Errorf("%w; in %s: %s", said, in.Name(), line(now))
		}
		if m.Status.ExecutionEpoch != now.Spec.Epoch || m.Status.Host != now.Spec.HostRef.Name {
			return fmt.Errorf("central shows the run at epoch %d on host %q: %w; in %s: %s", m.Status.ExecutionEpoch, m.Status.Host, said, in.Name(), line(now))
		}
		return nil
	}, w.lookBetween(w.cells[0], to)...)
	return now, err
}

// endsMove checks that nothing is left of the executions of m, but of the one that runs,
// and removes m. The host from is in service again.
func (w *world) endsMove(ctx context.Context, m *computev1alpha1.Machine, from *sim.Host, to *cell, runs string, executions ...string) error {
	c := w.cells[0]
	for _, name := range executions {
		if name != runs {
			if err := w.nothingOf(ctx, name, c, to); err != nil {
				return err
			}
		}
	}
	if err := w.remove(ctx, m); err != nil {
		return err
	}
	if to == c {
		return w.undrain(ctx, c, from)
	}
	return w.inService(ctx, c, from)
}

// grants are the volume grants of the scenario in a cell, and when the executions there
// became active. All are in one etcd, so the resource versions say what was first.
type grants struct {
	mu sync.Mutex
	// volume is a grant's volume at its provider, said what its host said last, and
	// released when its provider letGo of it, by the grant's name.
	volume   map[string]string
	said     map[string]*corev1alpha1.ReleaseStatement
	released map[string]int64
	// active is when an epoch became the one that may write: when its execution came to
	// be more than a place that is held, or the target of a live migration. By Machine and
	// epoch.
	active map[string]map[int64]int64
	cell   *cell
}

func (w *world) grants(ctx context.Context, c *cell) (*grants, error) {
	g := &grants{cell: c, volume: map[string]string{}, said: map[string]*corev1alpha1.ReleaseStatement{}, released: map[string]int64{}, active: map[string]map[int64]int64{}}
	ctx, cancel := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { cancel(); return nil })
	for _, l := range []client.ObjectList{&runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.MachineInstanceList{}} {
		events, err := c.api.Watch(ctx, l, client.InNamespace(w.ns))
		if err != nil {
			return nil, err
		}
		go func() {
			defer events.Stop()
			for e := range events.ResultChan() {
				if o, ok := e.Object.(client.Object); ok {
					g.see(e.Type, o)
				}
			}
		}()
	}
	return g, nil
}

func (g *grants) see(event watch.EventType, o client.Object) {
	revision, err := strconv.ParseInt(o.GetResourceVersion(), 10, 64)
	if err != nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	switch o := o.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		g.volume[o.Name] = o.Labels[storagev1alpha1.LabelVolumeUID]
		if g.released[o.Name] == 0 && (event == watch.Deleted || letGo(o)) {
			g.released[o.Name] = revision
		}
		for _, binding := range runtimev1alpha1.ReleaseStatements(o.Annotations) {
			signed, err := statement.Decode(o.Annotations[runtimev1alpha1.ReleaseStatementKey(binding)])
			if err != nil {
				continue // then the check misses it
			}
			said := &corev1alpha1.ReleaseStatement{}
			if proto.Unmarshal(signed.GetStatement(), said) == nil {
				g.said[o.Name] = said
			}
		}
	case *runtimev1alpha1.MachineInstance:
		epochs := g.active[o.Spec.MachineRef.Name]
		if epochs == nil {
			epochs = map[int64]int64{}
			g.active[o.Spec.MachineRef.Name] = epochs
		}
		if epochs[o.Spec.Epoch] == 0 && event != watch.Deleted && o.Spec.Role == runtimev1alpha1.RoleExecution && o.Spec.Reservation == nil {
			epochs[o.Spec.Epoch] = revision
		}
	}
}

// blockedFirst checks how the n-th run of m, whose host rebooted, ended: the host said only
// that its boot is over, the storage blocks what it had given to that boot, and only
// after both its provider let go of the grant. If m goesOn in the same cell, no later epoch
// was active before that. One may be there as the target of a live migration, which cannot
// write: a drain begins one if the cell does not know of the reboot yet. blocks is how many
// boots have had the disk and are over. Nobody made a Fence.
func (w *world) blockedFirst(ctx context.Context, g *grants, m *computev1alpha1.Machine, n int64, goesOn bool, blocks int) error {
	volume, err := w.wentFirst(ctx, g, m, n, goesOn, "the word of its host that the generation is over, unsettled", func(said *corev1alpha1.ReleaseStatement) bool {
		return said.GetOutcome() == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE && said.GetUnsureReason() == corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER && !said.GetSettled()
	})
	if err != nil {
		return err
	}
	if w.fixture.Volume != nil {
		leaveOut(ctx, "not checked: that the storage blocks what the boot before had, as only the simulated one says it by volume")
		return nil
	}
	now, err := w.env.Holdings(ctx)
	if err != nil {
		return err
	}
	var kept []string
	for _, h := range now {
		for _, b := range h.Blocks {
			if strings.HasPrefix(b, "client ") && strings.HasSuffix(b, " of volume "+volume) {
				kept = append(kept, b)
			}
		}
	}
	if len(kept) != blocks {
		return w.unexpected(fmt.Sprintf("the storage blocks the %d clients that boots before had of the volume %s", blocks, volume), fmt.Errorf("it blocks %q", kept), 0)
	}
	return nil
}

// wentFirst checks that the provider letGo of the volume grant of the n-th run of m, and that
// is holds for the last that its host said of it; word says so in the report. If m goesOn in
// the same cell, no later epoch was active before that.
// Nobody made a Fence, but for one that decided. It returns the grant's volume at its provider.
func (w *world) wentFirst(ctx context.Context, g *grants, m *computev1alpha1.Machine, n int64, goesOn bool, word string, is func(*corev1alpha1.ReleaseStatement) bool) (volume string, err error) {
	epoch, look := w.nth(m, n), w.in(g.cell, "get volumeattachments,machineinstances -o yaml")
	grant := copyName(m.Name, epoch) + "." + volumeName
	var released, next, active int64
	if err := w.await(ctx, fmt.Sprintf("the provider let go of the VolumeAttachment %s, with %s", grant, word), func() error {
		g.mu.Lock()
		defer g.mu.Unlock()
		volume, released, next, active = g.volume[grant], g.released[grant], 0, 0
		for e, at := range g.active[m.Name] {
			if e > epoch && (active == 0 || at < active) {
				next, active = e, at
			}
		}
		said := g.said[grant]
		if released == 0 || active == 0 && goesOn || !is(said) {
			return fmt.Errorf("it did at resource version %d, the next epoch was active at %d (0 is not at all), and the host said %v", released, active, said)
		}
		return nil
	}, look); err != nil {
		return "", err
	}
	if goesOn && released > active {
		return "", w.unexpected(fmt.Sprintf("the provider let go of the VolumeAttachment %s before the MachineInstance %s is active: otherwise two copies of the Machine could write to its volume", grant, copyName(m.Name, next)),
			fmt.Errorf("the instance was active at resource version %d, and the provider let go of the grant at %d", active, released), 0,
			look, "the lifecycle controller of "+g.cell.Name())
	}
	if err := w.notCutOff(ctx, g.cell, m); err != nil {
		return "", fmt.Errorf("a host that lives, or rebooted, needs no Fence:\n%w", err)
	}
	return volume, nil
}
