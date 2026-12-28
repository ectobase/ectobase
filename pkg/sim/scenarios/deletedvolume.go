//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// A Volume that is deleted while a Machine has it stays until that Machine lets it go. Until
// then the Machine can do with it what it could before: these scenarios have it do that.

var deletedVolume = scenario("deleted-volume",
	"The volume of a VM that runs is deleted. It stays, and says who has it. The VM is switched off and on, moves away from a drained host, and moves offline to another cell and back. It runs each time, with its disk. Another Machine that names the volume does not get it, also not once the first Machine is deleted: then the volume goes.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		here, there := w.cells[0], w.cells[1]
		m, err := w.runsOnDeleted(ctx)
		if err != nil {
			return err
		}
		watched := w.watchHolder(ctx, m.Name)
		late := w.machine("late", w.cells, withVolume(m.Name))
		if err := w.central.Create(ctx, late); err != nil {
			return err
		}

		if err := w.power(ctx, m, computev1alpha1.PowerOff); err != nil {
			return err
		}
		if err := w.isAt(ctx, m, computev1alpha1.MachineStateStopped, 1); err != nil {
			return err
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOn); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 1); err != nil {
			return fmt.Errorf("the VM was switched off and on:\n%w", err)
		}
		_, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, here, h, false) })
		if err := w.setDrain(ctx, here, h, true); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 2); err != nil {
			return fmt.Errorf("the host %s is drained:\n%w", h.Name(), err)
		}
		if err := errors.Join(w.drained(ctx, here, h), w.undrain(ctx, here, h)); err != nil {
			return err
		}
		if err := w.move(ctx, m, there); err != nil {
			return err
		}
		if err := w.move(ctx, m, here); err != nil {
			return err
		}
		if err := w.goesWithMachine(ctx, m); err != nil {
			return err
		}
		if err := watched(); err != nil {
			return err
		}
		return w.stays(ctx, 5*time.Second, "the Machine late, which never had the deleted volume, never starts", func() error {
			if err := w.central.Get(ctx, w.key(late.Name), late); err != nil {
				return err
			}
			if late.Status.State == computev1alpha1.MachineStateRunning || late.Status.Host != "" {
				return errors.New(machineLine(late))
			}
			return nil
		}, w.inCentral("get machine late -o yaml"))
	}, TwoHosts, TwoCells)

var deletedVolumeLive = scenario("deleted-volume-live",
	"The volume of a VM that runs is deleted. An operator moves the VM live to another cell, and it is never told to stop. The volume goes once the Machine is deleted.",
	func(ctx context.Context, w *world) error {
		stops, err := w.watchStops(ctx, w.cells[0].api, w.cells[1].api)
		if err != nil {
			return err
		}
		m, err := w.runsOnDeleted(ctx)
		if err != nil {
			return err
		}
		if err := w.liveNetwork(ctx); err != nil {
			return err
		}
		old := w.run(m, 1)
		if err := w.moveTo(ctx, m, w.cells[1], computev1alpha1.MigrationModeLive); err != nil {
			return err
		}
		if err := stops.power(old); err != nil {
			return w.unexpected("the VM is not stopped for the live move", err, 0)
		}
		return w.goesWithMachine(ctx, m)
	}, TwoCells, LiveNetwork)

var deletedVolumeHostLost = withLoss("deleted-volume-host-lost",
	"The volume of a VM that runs is deleted, and then the VM's host is lost. Its cell has no room for it and gives it back, and central starts it in another cell, with its disk. The volume goes once the Machine is deleted.",
	func(ctx context.Context, w *world) error {
		l, err := w.lostInFullCell(ctx, false)
		if err != nil {
			return err
		}
		if err := w.deletesInUse(ctx, l.m); err != nil {
			return err
		}
		if err := w.cutOffAndGivenBack(ctx, l, func() error { return nil }); err != nil {
			return err
		}
		if err := w.wentToTheOther(ctx, l); err != nil {
			return err
		}
		return w.goesWithMachine(ctx, l.m)
	}, TwoHosts, TwoCells)

// runsOnDeleted makes the Machine vm in the first cell, and deletes its volume once it runs.
func (w *world) runsOnDeleted(ctx context.Context) (*computev1alpha1.Machine, error) {
	if err := w.volume(ctx, "vm"); err != nil {
		return nil, err
	}
	m := w.machine("vm", w.cells[:1], withVolume("vm"))
	if err := w.create(ctx, m); err != nil {
		return nil, err
	}
	return m, w.deletesInUse(ctx, m)
}

// deletesInUse deletes the volume of m, which has its name, and waits until the Volume says
// that m has it.
func (w *world) deletesInUse(ctx context.Context, m *computev1alpha1.Machine) error {
	vol := &storagev1alpha1.Volume{}
	if err := w.central.Get(ctx, w.key(m.Name), vol); err != nil {
		return err
	}
	if err := w.central.Delete(ctx, vol); err != nil {
		return err
	}
	return w.await(ctx, "the deleted Volume "+vol.Name+" says that the Machine "+m.Name+" has it (Ready is InUse)", func() error {
		if err := w.central.Get(ctx, w.key(m.Name), vol); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady); c == nil ||
			c.Reason != storagev1alpha1.ReasonInUse || !strings.Contains(c.Message, "Machine "+m.Name) {
			return errors.New(line(vol) + "; " + conditions(vol.Status.Conditions))
		}
		return nil
	}, w.inCentral("get volume "+vol.Name+" -o yaml"))
}

// goesWithMachine deletes m, and waits until its deleted volume, which has its name, is gone.
func (w *world) goesWithMachine(ctx context.Context, m *computev1alpha1.Machine) error {
	if err := w.remove(ctx, m); err != nil {
		return err
	}
	return w.await(ctx, "the deleted Volume "+m.Name+" is gone, as nobody has it any more", func() error {
		return isGone(ctx, w.central, w.key(m.Name), &storagev1alpha1.Volume{})
	}, w.inCentral("get volumes,volumeattachments -o yaml"))
}
