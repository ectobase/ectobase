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
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
)

const extraVolume = "extra"

var liveDisk = scenario("live-disk",
	"A VM that runs gets another disk at once, although the first answer about it is lost. Its host is drained, and it moves live with both disks. It gives the new one back, gets it again, and moves live once more. All the while it is never stopped.",
	func(ctx context.Context, w *world) error {
		c, m, from, stops, err := w.runsForDisks(ctx, "live-disk")
		if err != nil {
			return err
		}
		if err := from.LoseAnswers(ctx, "AttachVolume", 1); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: a disk whose first answer is lost, as the machine runtime is not simulated")
		} else if err != nil {
			return err
		}
		if err := w.addsExtra(ctx, m); err != nil {
			return err
		}
		if err := w.devices(ctx, m, from, []string{volumeName, extraVolume}, nil); err != nil {
			return err
		}
		if err := w.showsDisk(ctx, m, true, ""); err != nil {
			return err
		}
		to, err := w.drainedLive(ctx, c, m, from, stops)
		if err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, to, extraVolume, &runtimev1alpha1.VolumeAttachment{}, withoutExtra); err != nil {
			return err
		}
		if err := w.showsNoDisk(ctx, m); err != nil {
			return err
		}
		if err := w.addsExtra(ctx, m); err != nil {
			return err
		}
		if err := w.devices(ctx, m, to, []string{volumeName, extraVolume}, nil); err != nil {
			return err
		}
		_, err = w.drainedLive(ctx, c, m, to, stops)
		return err
	}, TwoHosts)

var diskWhileDrained = scenario("disk-while-drained",
	"A host is drained while a new disk is on its way to a VM there. The VM runs on until the disk has arrived, and then moves live, with both disks. It is never stopped.",
	func(ctx context.Context, w *world) error {
		c, m, from, stops, err := w.runsForDisks(ctx, "awaits")
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return from.DelaysCalls(ctx, "AttachVolume", false) })
		if err := from.DelaysCalls(ctx, "AttachVolume", true); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: a disk that takes long to arrive, as the machine runtime is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		if err := w.addsExtra(ctx, m); err != nil {
			return err
		}
		if err := w.diskSays(ctx, c, m, runtimev1alpha1.ReasonVolumeNotPlugged); err != nil {
			return err
		}
		if err := w.showsDisk(ctx, m, false, "volume "+extraVolume); err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		if err := w.staysOn(ctx, c, m, from, "its disk is on its way"); err != nil {
			return err
		}
		if err := from.DelaysCalls(ctx, "AttachVolume", false); err != nil {
			return err
		}
		_, err = w.drainedLive(ctx, c, m, from, stops)
		return err
	}, TwoHosts)

var stuckDiskWhileDrained = scenario("stuck-disk-while-drained",
	"A VM gave a disk up, but its guest does not let go of it. The VM runs on, and says so. Then its host is drained: after a short wait the VM moves without its memory, as the stop of its guest frees the disk. Nothing is cut off, and another Machine gets the disk.",
	func(ctx context.Context, w *world) error {
		c, m, from, _, err := w.runsForDisks(ctx, "keeps")
		if err != nil {
			return err
		}
		if err := w.addsExtra(ctx, m); err != nil {
			return err
		}
		if err := w.devices(ctx, m, from, []string{volumeName, extraVolume}, nil); err != nil {
			return err
		}
		stuck, err := w.attachment(ctx, m, extraVolume)
		if err != nil {
			return err
		}
		// An unplug that does nothing is what the host sees of such a guest.
		w.atTheEnd(func(ctx context.Context) error { return from.DelaysCalls(ctx, "DetachVolume", false) })
		if err := from.DelaysCalls(ctx, "DetachVolume", true); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: a guest that does not let go of a disk, as the machine runtime is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		if err := w.edit(ctx, m, withoutExtra); err != nil {
			return err
		}
		if err := w.diskSays(ctx, c, m, runtimev1alpha1.ReasonVolumeDetachFailed); err != nil {
			return err
		}
		if err := w.showsDisk(ctx, m, true, "waits for the guest"); err != nil {
			return err
		}
		has := func() error {
			have, err := from.Devices(ctx)
			if err != nil {
				return err
			}
			if at, err := w.whereIs(ctx, from, stuck); err != nil {
				return err
			} else if !slices.Contains(have, stuck.id) || at.missing() != nil {
				return fmt.Errorf("the VM has %q (%v)", have, at.missing())
			}
			return nil
		}
		if err := w.stays(ctx, 3*time.Second, "the host and the backend keep the disk for as long as the guest has it", has, w.in(c, "get machineinstances,volumeattachments -o yaml")); err != nil {
			return err
		}

		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 2); err != nil {
			return fmt.Errorf("the host %s is drained:\n%w", from.Name(), err)
		}
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		if x.Spec.HostRef.Name == from.Name() || x.Spec.Migration != nil && x.Spec.Migration.ReceiveAttemptID != "" {
			return w.unexpected("the VM runs on another host, and did not come there live, as its guest had a disk more", errors.New(line(x)), 0, w.in(c, "get machineinstances -o yaml"))
		}
		if err := w.devices(ctx, m, w.hostNamed(c, x.Spec.HostRef.Name), []string{volumeName}, nil); err != nil {
			return err
		}
		if err := w.showsNoDisk(ctx, m); err != nil {
			return err
		}
		if err := w.drained(ctx, c, from); err != nil {
			return err
		}
		if err := errors.Join(from.DelaysCalls(ctx, "DetachVolume", false), w.undrain(ctx, c, from)); err != nil {
			return err
		}
		next := w.machine("next", []*cell{c}, withVolume(extraVolume))
		if err := w.create(ctx, next); err != nil {
			return fmt.Errorf("the Machine %s gave the Volume %s back:\n%w", m.Name, extraVolume, err)
		}
		return w.holds(ctx, next, extraVolume, 3)
	}, TwoHosts)

var moreDisksThanMoveLive = scenario("more-disks-than-move-live",
	"A VM gets more disks than the operator lets move live. It gets them all, and its Machine says that it cannot move live. Its host is drained, and it moves without its memory. It gives one disk back, the Machine says nothing any more, and the next drain moves it live.",
	func(ctx context.Context, w *world) error {
		c, m, from, _, err := w.runsForDisks(ctx, "many")
		if err != nil {
			return err
		}
		names := []string{volumeName, extraVolume}
		for i := len(names); i <= wire.MaxLiveVolumes; i++ {
			name := fmt.Sprintf("more-%d", i)
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			names = append(names, name)
		}
		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) {
			for _, name := range names[1:] {
				s.Volumes = append(s.Volumes, computev1alpha1.MachineVolume{Name: name, VolumeRef: computev1alpha1.LocalObjectReference{Name: name}})
			}
		}); err != nil {
			return err
		}
		if err := w.devices(ctx, m, from, names, nil); err != nil {
			return err
		}
		if err := w.saysLiveMigratable(ctx, m, "volumes, and at most"); err != nil {
			return err
		}

		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 2); err != nil {
			return fmt.Errorf("the host %s is drained:\n%w", from.Name(), err)
		}
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		if x.Spec.HostRef.Name == from.Name() || x.Spec.Migration != nil && x.Spec.Migration.ReceiveAttemptID != "" {
			return w.unexpected("the VM runs on another host, and did not come there live, as it has too many disks", errors.New(line(x)), 0, w.in(c, "get machineinstances -o yaml"))
		}
		to := w.hostNamed(c, x.Spec.HostRef.Name)
		if err := w.devices(ctx, m, to, names, nil); err != nil {
			return err
		}
		if err := errors.Join(w.drained(ctx, c, from), w.undrain(ctx, c, from)); err != nil {
			return err
		}
		if err := w.saysLiveMigratable(ctx, m, "volumes, and at most"); err != nil {
			return err
		}

		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) { s.Volumes = s.Volumes[:len(s.Volumes)-1] }); err != nil {
			return err
		}
		if err := w.devices(ctx, m, to, names[:len(names)-1], nil); err != nil {
			return err
		}
		if err := w.saysLiveMigratable(ctx, m, ""); err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, c.api)
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, to, false) })
		if err := w.setDrain(ctx, c, to, true); err != nil {
			return err
		}
		if _, _, err := w.wentLive(ctx, c, m, to, stops); err != nil {
			return fmt.Errorf("the host %s is drained:\n%w", to.Name(), err)
		}
		return nil
	}, TwoHosts)

// saysLiveMigratable waits until the Machine m says that its VM cannot move live, with why in
// its message, or until it says nothing of that if why is "".
func (w *world) saysLiveMigratable(ctx context.Context, m *computev1alpha1.Machine, why string) error {
	return w.await(ctx, fmt.Sprintf("%s says why its VM cannot move live: %q", m.Name, why), func() error {
		now := &computev1alpha1.Machine{}
		if err := w.central.Get(ctx, w.key(m.Name), now); err != nil {
			return err
		}
		says := meta.FindStatusCondition(now.Status.Conditions, computev1alpha1.ConditionLiveMigratable)
		if why == "" && says == nil || why != "" && says != nil && says.Status == metav1.ConditionFalse && strings.Contains(says.Message, why) {
			return nil
		}
		return fmt.Errorf("LiveMigratable: %+v", says)
	}, w.inCentral("get machines,machineinstances,volumeattachments -o yaml"))
}

// runsForDisks makes the Volumes disk and extra, and a Machine that runs with the first.
func (w *world) runsForDisks(ctx context.Context, name string) (*cell, *computev1alpha1.Machine, *sim.Host, *stops, error) {
	c := w.cells[0]
	stops, err := w.watchStops(ctx, c.api)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if err := errors.Join(w.volume(ctx, "disk"), w.volume(ctx, extraVolume)); err != nil {
		return nil, nil, nil, nil, err
	}
	m := w.machine(name, []*cell{c}, withVolume("disk"))
	if err := w.create(ctx, m); err != nil {
		return nil, nil, nil, nil, err
	}
	_, h, err := w.cellOf(ctx, m)
	return c, m, h, stops, err
}

func (w *world) addsExtra(ctx context.Context, m *computev1alpha1.Machine) error {
	return w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) {
		s.Volumes = append(s.Volumes, computev1alpha1.MachineVolume{Name: extraVolume, VolumeRef: computev1alpha1.LocalObjectReference{Name: extraVolume}})
	})
}

func withoutExtra(s *computev1alpha1.MachineSpec) { s.Volumes = s.Volumes[:1] }

// diskSays waits until the VM of m runs, and is Ready with reason.
func (w *world) diskSays(ctx context.Context, c *cell, m *computev1alpha1.Machine, reason string) error {
	return w.await(ctx, "the VM of "+m.Name+" runs, and says "+reason, func() error {
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		ready := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionReady)
		if !running(x) || ready == nil || ready.Status != metav1.ConditionTrue || ready.Reason != reason {
			return errors.New(line(x))
		}
		return nil
	}, w.in(c, "get machineinstances,volumeattachments -o yaml"))
}

// showsDisk waits until the Machine m itself says of the disk extra whether the VM has it,
// under the serial number of its Volume, and what it waits for: nothing, or something with
// says in it.
func (w *world) showsDisk(ctx context.Context, m *computev1alpha1.Machine, attached bool, says string) error {
	vol := &storagev1alpha1.Volume{}
	if err := w.central.Get(ctx, w.key(extraVolume), vol); err != nil {
		return err
	}
	return w.await(ctx, fmt.Sprintf("%s says that its VM has the disk %s: %t (%q)", m.Name, extraVolume, attached, says), func() error {
		now := &computev1alpha1.Machine{}
		if err := w.central.Get(ctx, w.key(m.Name), now); err != nil {
			return err
		}
		for _, v := range now.Status.Volumes {
			if v.Name == extraVolume && v.VolumeUID == vol.UID && v.Serial == storagev1alpha1.Serial(vol.UID) && v.Attached == attached &&
				(v.Message == "") == (says == "") && strings.Contains(v.Message, says) {
				return nil
			}
		}
		return fmt.Errorf("status.volumes: %+v", now.Status.Volumes)
	}, w.inCentral("get machines,machineinstances,volumeattachments -o yaml"))
}

// showsNoDisk waits until the Machine m says nothing of the disk extra any more.
func (w *world) showsNoDisk(ctx context.Context, m *computev1alpha1.Machine) error {
	return w.await(ctx, m.Name+" lists the disk "+extraVolume+" no longer", func() error {
		now := &computev1alpha1.Machine{}
		if err := w.central.Get(ctx, w.key(m.Name), now); err != nil {
			return err
		}
		if slices.ContainsFunc(now.Status.Volumes, func(v computev1alpha1.MachineVolumeStatus) bool { return v.Name == extraVolume }) {
			return fmt.Errorf("status.volumes: %+v", now.Status.Volumes)
		}
		return nil
	}, w.inCentral("get machines,machineinstances,volumeattachments -o yaml"))
}

// staysOn checks for a while that the VM of m, the only one, runs on h, and looks for no other
// host, while why.
func (w *world) staysOn(ctx context.Context, c *cell, m *computev1alpha1.Machine, h *sim.Host, why string) error {
	return w.stays(ctx, 5*time.Second, "the VM of "+m.Name+" runs on while "+why+", and looks for no other host", func() error {
		all := &runtimev1alpha1.MachineInstanceList{}
		if err := c.api.List(ctx, all); err != nil {
			return err
		}
		for i := range all.Items {
			if x := &all.Items[i]; x.Namespace == w.ns && x.Spec.Role != runtimev1alpha1.RoleAssignment && (!running(x) || x.Spec.HostRef == nil || x.Spec.HostRef.Name != h.Name()) {
				return errors.New(line(x))
			}
		}
		return nil
	}, w.in(c, "get machineinstances,volumeattachments,networkattachments -o yaml"))
}

// drainedLive drains the host from, and checks that the VM of m goes live to the host it
// returns, and has devices there, both disks if none are given.
func (w *world) drainedLive(ctx context.Context, c *cell, m *computev1alpha1.Machine, from *sim.Host, stops *stops, devices ...string) (*sim.Host, error) {
	if len(devices) == 0 {
		devices = []string{volumeName, extraVolume}
	}
	w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
	if err := w.setDrain(ctx, c, from, true); err != nil {
		return nil, err
	}
	old, x, err := w.wentLive(ctx, c, m, from, stops)
	if err != nil {
		return nil, fmt.Errorf("the host %s is drained:\n%w", from.Name(), err)
	}
	to := w.hostNamed(c, x.Spec.HostRef.Name)
	if err := w.devices(ctx, m, to, devices, nil); err != nil {
		return nil, err
	}
	if err := errors.Join(w.drained(ctx, c, from), w.nothingOf(ctx, old, c)); err != nil {
		return nil, err
	}
	return to, w.undrain(ctx, c, from)
}
