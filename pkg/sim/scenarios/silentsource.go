//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var silentSource = withLoss("silent-source",
	"A cell moves a VM live away from a host that is well but never lets go of a disk. The VM starts from its disks where it moved to, and its Machine says what may be missing. First the host lets go of the other disk, and is not sure of the last writes. Then it lets go of none, and the Machine is deleted: it goes, and nobody waits for that host.",
	func(ctx context.Context, w *world) error { return w.silent(ctx, true) }, TwoCells, TwoHosts, Delegation)

var silentSourceByCentral = withLoss("silent-source-by-central",
	"The same for a VM that central moves, the second time to another cell.",
	func(ctx context.Context, w *world) error { return w.silent(ctx, false) }, TwoCells, TwoHosts, LiveNetwork)

func (w *world) silent(ctx context.Context, byCell bool) error {
	here, there := w.cells[0], w.cells[1]
	var class string
	var err error
	if byCell {
		class, err = w.delegated(ctx, "silent", smallVM)
	} else {
		class, err = w.class(ctx, "silent", smallVM)
	}
	if err != nil {
		return err
	}
	for _, h := range here.Hosts() {
		w.atTheEnd(func(ctx context.Context) error {
			return errors.Join(h.LosesWrites(ctx, false), h.KeepsDisks(ctx, false), h.Reboot(ctx), w.setDrain(ctx, here, h, false))
		})
	}
	for _, name := range []string{"silent", "silent-more"} {
		if err := w.volume(ctx, name); err != nil {
			return err
		}
	}
	m := w.machine("silent", w.cells[:1], withVolume("silent"), ofClass(class))
	m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{Name: "more", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "silent-more"}})
	writers := w.watchWriters(ctx)
	if err := w.create(ctx, m); err != nil {
		return err
	}
	was, err := w.placeOf(ctx, m)
	if err != nil {
		return err
	}
	drain := func(h *sim.Host) error { return w.setDrain(ctx, here, h, true) }
	if err := w.leavesUnsure(ctx, m, was, here, drain, func(h *sim.Host, ctx context.Context, on bool) error {
		return errors.Join(h.LosesWrites(ctx, on), h.KeepsADisk(ctx, on))
	}, false, nil); err != nil {
		return fmt.Errorf("the VM moves inside %s:\n%w", here.Name(), err)
	}
	// Only the end of its boot takes the disk from the host.
	if err := errors.Join(was.host.Reboot(ctx), w.undrain(ctx, here, was.host), w.nothingOf(ctx, was.x.Name, here)); err != nil {
		return err
	}

	if was, err = w.placeOf(ctx, m); err != nil {
		return err
	}
	to, order := here, drain
	if !byCell {
		to, order = there, func(*sim.Host) error {
			return errors.Join(w.allow(ctx, m, there), w.migrate(ctx, m, computev1alpha1.MigrationModeLive))
		}
	}
	if err := w.leavesUnsure(ctx, m, was, to, order, (*sim.Host).KeepsDisks, false, nil); err != nil {
		return fmt.Errorf("the VM moves to %s:\n%w", to.Name(), err)
	}
	if err := w.central.Delete(ctx, m); err != nil {
		return err
	}
	if err := w.await(ctx, "the deleted Machine is gone, although host "+was.host.Name()+" still has its disks", func() error {
		return isGone(ctx, w.central, w.key(m.Name), &computev1alpha1.Machine{})
	}, w.lookBetween(was.cell, to)...); err != nil {
		return err
	}
	if err := errors.Join(was.host.Reboot(ctx), w.nothingOf(ctx, was.x.Name, was.cell)); err != nil {
		return err
	}
	return writers()
}
