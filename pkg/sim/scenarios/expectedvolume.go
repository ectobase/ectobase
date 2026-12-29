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
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

var expectedVolume = scenario("expected-volume",
	"A VM that runs is to get another disk, with a UID (volumeUID) that the Volume of that name does not have. It does not get it, says why, and runs on. With the right UID it gets the disk. Then somebody takes that Volume away by force and makes another one under its name: the VM loses the disk, does not get the new one, and is never stopped. Another Machine that expects the new one gets it.",
	func(ctx context.Context, w *world) error {
		c, m, h, stops, err := w.runsForDisks(ctx, "expects")
		if err != nil {
			return err
		}
		run := w.run(m, 1)
		first, err := w.volumeNamed(ctx, extraVolume)
		if err != nil {
			return err
		}
		const other = types.UID("0f7e6a52-3c1d-4b8e-9a60-5d2c8b1e4f73")
		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) { s.Volumes = append(s.Volumes, expected(other)) }); err != nil {
			return err
		}
		if err := w.refusesExtra(ctx, m, first, other); err != nil {
			return err
		}

		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) { s.Volumes[1] = expected(first.UID) }); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, extraVolume}, nil); err != nil {
			return err
		}
		if w.fixture.Volume != nil {
			leaveOut(ctx, "not checked: a volume that is taken away by force and made again, as its data would stay at the storage")
			return w.neverStopped(stops, run)
		}

		old, err := w.attachment(ctx, m, extraVolume)
		if err != nil {
			return err
		}
		if err := w.central.Delete(ctx, first); err != nil {
			return err
		}
		if err := w.central.Patch(ctx, first, client.RawPatch(mergePatch, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
			return err
		}
		if err := w.volume(ctx, extraVolume); err != nil {
			return err
		}
		second, err := w.volumeNamed(ctx, extraVolume)
		if err != nil {
			return err
		}
		if err := w.await(ctx, "the VM of "+m.Name+" has the old disk no more", func() error {
			if have, err := h.Devices(ctx); err != nil {
				return err
			} else if slices.Contains(have, old.id) {
				return fmt.Errorf("it has %q", have)
			}
			return nil
		}, w.in(c, "get machineinstances,volumeattachments -o yaml")); err != nil {
			return err
		}
		if err := w.refusesExtra(ctx, m, second, first.UID); err != nil {
			return err
		}
		if err := w.neverStopped(stops, run); err != nil {
			return err
		}
		return w.create(ctx, w.machine("next", []*cell{c}, func(m *computev1alpha1.Machine) {
			m.Spec.Volumes = []computev1alpha1.MachineVolume{expected(second.UID)}
		}))
	})

// expected is the disk extra, of the Volume with uid.
func expected(uid types.UID) computev1alpha1.MachineVolume {
	return computev1alpha1.MachineVolume{Name: extraVolume, VolumeRef: computev1alpha1.LocalObjectReference{Name: extraVolume}, VolumeUID: uid}
}

func (w *world) volumeNamed(ctx context.Context, name string) (*storagev1alpha1.Volume, error) {
	vol := &storagev1alpha1.Volume{}
	return vol, w.central.Get(ctx, w.key(name), vol)
}

// refusesExtra waits until m says that vol is not the Volume with the UID want, which it
// expects, and checks that it does not take it.
func (w *world) refusesExtra(ctx context.Context, m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, want types.UID) error {
	look := w.inCentral("get machines,machineinstances,volumes,volumeattachments -o yaml")
	if err := w.await(ctx, fmt.Sprintf("the Machine %s says that the Volume %s has another UID than it expects", m.Name, vol.Name), func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionVolumesReady); c == nil || c.Reason != computev1alpha1.ReasonVolumeUIDMismatch ||
			!strings.Contains(c.Message, string(vol.UID)) || !strings.Contains(c.Message, string(want)) {
			return errors.New(conditions(m.Status.Conditions))
		}
		return nil
	}, look); err != nil {
		return err
	}
	return w.stays(ctx, 2*time.Second, "nobody has the Volume "+vol.Name+", and the VM runs on", func() error {
		now, err := w.volumeNamed(ctx, vol.Name)
		if err != nil {
			return err
		}
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		if now.UID != vol.UID || now.Status.Holder != nil || now.Status.AttachmentEpoch != 0 || m.Status.State != computev1alpha1.MachineStateRunning {
			return fmt.Errorf("%s; %s", line(now), machineLine(m))
		}
		return nil
	}, look)
}

// neverStopped checks that the VM of run was not stopped.
func (w *world) neverStopped(s *stops, run string) error {
	if err := errors.Join(s.of(run), s.power(run)); err != nil {
		return w.unexpected("the VM is never stopped", err, 0)
	}
	return nil
}
