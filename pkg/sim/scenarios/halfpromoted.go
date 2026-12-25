//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// halfPromoted needs a provider that keeps to the rules of a prepared delegation
// (core.Delegation in ERI): a target whose promotion began may write, and is cut off by
// whatever ends that delegation. Its epoch does not say so: it lies above central's Fence.
//
// Two safeguards stand one behind the other. That Fence cuts the target off, and so does
// the release of the base grant, before anybody else gets the volume. So the scenario
// passes with a storage whose Fence leaves the target alone. It fails if both do.
var halfPromoted = withLoss("half-promoted",
	"A VM goes live to another cell. The storage gives the new host the right to write, and stops before that is on record; then the new host is lost. Central decides that nobody has the VM, and it starts anew on another host, though the lost one says nothing, and nobody else can write to its disk. Nothing of the move stays behind once that is back.",
	func(ctx context.Context, w *world) error {
		m, err := w.mayGoLive(ctx)
		if err != nil {
			return err
		}
		from, to := w.cells[0], w.cells[1]
		vol := &storagev1alpha1.Volume{}
		if err := w.central.Get(ctx, w.key("vm"), vol); err != nil {
			return err
		}
		if vol.Status.VolumePoolRef == nil {
			return w.unexpected("the Volume of a VM that runs has a pool", errors.New(line(vol)), 0)
		}
		storage := w.env.Provider(vol.Status.VolumePoolRef.Name)
		if err := storage.HalfPromotes(ctx, true); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: a promotion that stops half way, as the storage is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		// Until the end: the provider asks for the promotion again, and would finish it.
		w.atTheEnd(func(ctx context.Context) error { return storage.HalfPromotes(ctx, false) })
		check, err := w.watchHandOver(ctx, m, from, to)
		if err != nil {
			return err
		}
		if err := w.drainAll(ctx, from); err != nil {
			return err
		}
		look := w.lookBetween(from, to)
		assignment, prepared := copyName(m.Name, m.Status.Epoch), m.Status.DelegatedUpToEpoch+2
		var target *sim.Host
		if err := w.await(ctx, "the storage begins to promote the target in "+to.Name(), func() error {
			all, err := w.env.Holdings(ctx)
			if err != nil {
				return err
			}
			for _, h := range all {
				if len(h.HalfPromoted) > 0 {
					e, err := w.handover(ctx, to, copyName(m.Name, prepared), runtimev1alpha1.HandoverReceiving)
					if err != nil {
						return err
					}
					target = w.hostNamed(to, e.HostRef.Name)
					return nil
				}
			}
			return errors.New("it did not yet")
		}, look...); err != nil {
			return err
		}

		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, to, target) })
		check.lose(target)
		if err := target.Kill(ctx); err != nil {
			return err
		}
		if err := w.startsAnew(ctx, m, to, prepared, look); err != nil {
			return fmt.Errorf("after the host %s was lost, whose right to write is not on record:\n%w", target.Name(), err)
		}
		if err := w.nothingOf(ctx, assignment, from); err != nil {
			return err
		}
		if err := w.nothingOf(ctx, copyName(m.Name, prepared)); err != nil {
			return err
		}
		// What the cell to has of it is held by the lost host.
		if err := w.returnHost(ctx, to, target); err != nil {
			return err
		}
		if err := w.nothingOf(ctx, copyName(m.Name, prepared), to); err != nil {
			return err
		}
		return check.end(ctx, from.Name(), "->"+to.Name(), "central", to.Name())
	}, TwoCells, TwoHosts, Delegation)

// oneWriter: no storage lets clients of two attachments write to one volume.
func (w *world) oneWriter(ctx context.Context) error {
	all, err := w.env.Holdings(ctx)
	if err != nil {
		return nil // nobody knows at the moment
	}
	for _, h := range all {
		if len(h.Contested) > 0 {
			return fmt.Errorf("%s lets more than one write: %s", h.Part, strings.Join(h.Contested, "; "))
		}
	}
	return nil
}
