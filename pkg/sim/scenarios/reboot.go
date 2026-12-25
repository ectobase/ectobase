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

	"google.golang.org/protobuf/proto"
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
		small, err := w.alwaysRecovers(ctx)
		if err != nil {
			return err
		}
		c := w.cells[0]
		half, err := w.more(ctx, c, false)
		if err != nil {
			return err
		}
		big, err := w.class(ctx, "big", half, computev1alpha1.RecoveryPolicyFenceAndRecover)
		if err != nil {
			return err
		}
		// A big one on each host, as two do not fit on one, and a small one beside one of them.
		on := map[string][]*computev1alpha1.Machine{}
		var rebooted *sim.Host
		grants, err := w.grants(ctx)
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
			if err := w.runs(ctx, m, 2); err != nil {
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
		if slices.ContainsFunc(runs, func(r sim.Run) bool { return r.Epoch == 1 }) {
			return w.unexpected("the rebooted host "+rebooted.Name()+" starts no VM of before its reboot", fmt.Errorf("its runtime was asked to run %+v", runs), 0)
		}
		for host, machines := range on {
			if host == rebooted.Name() {
				continue
			}
			for _, m := range machines {
				if err := w.runs(ctx, m, 1); err != nil {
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
			if s := m.Status; s.State != computev1alpha1.MachineStateRunning || s.Epoch < 3 || s.Host == "" || s.Host == rebooted.Name() {
				return errors.New(machineLine(m))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml")); err != nil {
			return err
		}
		if err := w.blockedFirst(ctx, grants, m, 2, true, 2); err != nil {
			return err
		}
		if err := w.runs(ctx, m, m.Status.Epoch); err != nil {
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
		if err := w.blockedFirst(ctx, grants, m, m.Status.Epoch, false, 3); err != nil {
			return err
		}
		if err := w.remove(ctx, m); err != nil {
			return err
		}

		// A Machine is off while its host reboots. Powered on, it starts like any other: at
		// once after the reboot, or once the host is in service again. Until then it stays
		// Stopped, as it is to be off.
		for epoch := int64(1); epoch <= 2; epoch++ {
			if err := w.power(ctx, heir, computev1alpha1.PowerOff); err != nil {
				return err
			}
			if err := w.reaches(ctx, heir, computev1alpha1.MachineStateStopped, epoch); err != nil {
				return err
			}
			_, last, err = w.cellOf(ctx, heir)
			if err != nil {
				return err
			}
			if err := last.Reboot(ctx); err != nil {
				return err
			}
			if epoch == 2 {
				if err := w.await(ctx, "the host "+last.Name()+" works under another generation than the one before its reboot", func() error {
					inst, host := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.Host{}
					if err := errors.Join(c.api.Get(ctx, w.key(copyName(heir.Name, epoch)), inst), c.api.Get(ctx, client.ObjectKey{Name: last.Name()}, host)); err != nil {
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
				if err := w.reaches(ctx, heir, computev1alpha1.MachineStateStopped, epoch); err != nil {
					return fmt.Errorf("it is off, and its host %s rebooted:\n%w", last.Name(), err)
				}
			}
			if err := w.power(ctx, heir, computev1alpha1.PowerOn); err != nil {
				return err
			}
			if err := w.runs(ctx, heir, epoch+1); err != nil {
				return fmt.Errorf("it was off while the host %s rebooted, and was powered on then:\n%w", last.Name(), err)
			}
			if err := w.blockedFirst(ctx, grants, heir, epoch, true, int(epoch)+3); err != nil {
				return err
			}
		}
		return nil
	}, TwoHosts)

// grants are the volume grants of the scenario in central, and when the instances
// became active. All are in one etcd, so the resource versions say what was first.
type grants struct {
	mu sync.Mutex
	// volume is a grant's volume at its provider, said what its host said last, and gone
	// when it was deleted, by the grant's name.
	volume map[string]string
	said   map[string]*corev1alpha1.ReleaseStatement
	gone   map[string]int64
	// active is when an epoch became the one that may write: with its instance, or with
	// the promotion of a migration's target. By Machine and epoch.
	active map[string]map[int64]int64
}

func (w *world) grants(ctx context.Context) (*grants, error) {
	g := &grants{volume: map[string]string{}, said: map[string]*corev1alpha1.ReleaseStatement{}, gone: map[string]int64{}, active: map[string]map[int64]int64{}}
	ctx, cancel := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { cancel(); return nil })
	for _, l := range []client.ObjectList{&runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.MachineInstanceList{}} {
		events, err := w.central.Watch(ctx, l, client.InNamespace(w.ns))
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
		if event == watch.Deleted {
			g.gone[o.Name] = revision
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
		if epochs[o.Spec.Epoch] == 0 && event != watch.Deleted && o.Spec.Role == runtimev1alpha1.RoleActive {
			epochs[o.Spec.Epoch] = revision
		}
	}
}

// blockedFirst checks how epoch of m, whose host rebooted, ended: the host said only
// that its boot is over, the storage blocks what it had given to that boot, and only
// after both the grant went. If m goesOn, no later epoch was active before that. One may
// be there as the target of a live migration, which cannot write: a drain begins one if
// central does not know of the reboot yet. blocks is how many boots have had the disk and
// are over. Nobody made a Fence.
func (w *world) blockedFirst(ctx context.Context, g *grants, m *computev1alpha1.Machine, epoch int64, goesOn bool, blocks int) error {
	grant := copyName(m.Name, epoch) + "." + volumeName
	var volume string
	var gone, next, active int64
	if err := w.await(ctx, fmt.Sprintf("the VolumeAttachment %s went with the word of its host that the generation is over, unsettled", grant), func() error {
		g.mu.Lock()
		defer g.mu.Unlock()
		volume, gone, next, active = g.volume[grant], g.gone[grant], 0, 0
		for e, at := range g.active[m.Name] {
			if e > epoch && (active == 0 || at < active) {
				next, active = e, at
			}
		}
		said := g.said[grant]
		if gone == 0 || active == 0 && goesOn || said.GetOutcome() != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE ||
			said.GetUnsureReason() != corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER || said.GetSettled() {
			return fmt.Errorf("it went at resource version %d, the next epoch was active at %d (0 is not at all), and the host said %v", gone, active, said)
		}
		return nil
	}, w.inCentral("get volumeattachments,machineinstances -o yaml")); err != nil {
		return err
	}
	if goesOn && gone > active {
		return w.unexpected(fmt.Sprintf("the VolumeAttachment %s is gone before the MachineInstance %s is active: otherwise two copies of the Machine could write to its volume", grant, copyName(m.Name, next)),
			fmt.Errorf("the instance was active at resource version %d, and the grant went at %d", active, gone), 0,
			w.inCentral("get volumeattachments,machineinstances -o yaml"), "the lifecycle controller of central")
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := w.central.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
		return err
	}
	if len(fences.Items) > 0 {
		return w.unexpected("the reboot of a host needs no Fence", errors.New(line(&fences.Items[0])), 0, w.inCentral("get fences -o yaml"))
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
