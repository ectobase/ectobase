//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var hostReturn = withLoss("host-return",
	"A host whose computelet only restarts keeps its VM. A host that nobody hears of for longer loses it to another host, while the old VM still runs and is cut off; back without a reboot, the host ends the old VM, and then takes the same Machine again. A VM that no other host takes starts again as soon as its lost host is back.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		class, err := w.alwaysRecovers(ctx)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "vm"); err != nil {
			return err
		}
		order, err := w.record(ctx)
		if err != nil {
			return err
		}
		m := w.machine("vm", w.cells[:1], withVolume("vm"), ofClass(class))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		c, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, h) })

		// Too short to be lost.
		away := time.Now()
		if err := errors.Join(h.Kill(ctx), h.Start(ctx)); err != nil {
			return err
		}
		if err := w.inventory(ctx, c, h.Name(), "the VM runs on after the computelet of "+h.Name()+" restarted", away,
			func(i *runtimev1alpha1.HostInventory) bool {
				return i.Machines == 1 && len(i.UnresolvedOperations) == 0
			}); err != nil {
			return err
		}
		if err := w.runs(ctx, m, 1); err != nil {
			return fmt.Errorf("the computelet of %s only restarted:\n%w", h.Name(), err)
		}
		fences := &runtimev1alpha1.FenceList{}
		if err := w.central.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
			return err
		}
		if len(fences.Items) > 0 {
			return w.unexpected("nobody is cut off as a computelet restarts", errors.New(line(&fences.Items[0])), 0, w.inCentral("get fences -o yaml"))
		}

		// Now for longer. The VM and the computelet run on, but no request leaves the host.
		old, err := w.grantIDs(ctx, m)
		if err != nil {
			return err
		}
		before, err := w.holders(ctx, old)
		if err != nil {
			return err
		}
		if err := h.Pause(ctx); err != nil {
			return err
		}
		if err := w.recovered(ctx, m, "vm", runtimev1alpha1.FenceReasonHostLost); err != nil {
			return fmt.Errorf("after the loss of the host %s:\n%w", h.Name(), err)
		}
		if err := w.fencedFirst(ctx, order, m.Name); err != nil {
			return err
		}
		_, now, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		if now.Name() == h.Name() {
			return w.unexpected("the Machine is on another host than "+h.Name(), errors.New(machineLine(m)), 0)
		}
		if err := w.onlyTheHost(ctx, m, h, old, before); err != nil {
			return err
		}

		// Back without a reboot, with every request that it could not send.
		returned := time.Now()
		if err := h.Resume(ctx); err != nil {
			return err
		}
		if err := w.inService(ctx, c, h); err != nil {
			return err
		}
		if err := w.inventory(ctx, c, h.Name(), "the returned host "+h.Name()+" ended the old VM", returned,
			func(i *runtimev1alpha1.HostInventory) bool {
				return i.Machines == 0 && len(i.ForeignAttachments) == 0 && len(i.UnresolvedOperations) == 0
			}); err != nil {
			return err
		}
		if err := w.nothingOf(ctx, copyName(m.Name, 1), c); err != nil {
			return err
		}
		if err := w.runs(ctx, m, 2); err != nil {
			return fmt.Errorf("the host %s, which ran an earlier epoch, is back:\n%w", h.Name(), err)
		}

		// The same Machine, with the same volume, on the host that it was cut off from.
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, now, false) })
		for _, other := range c.Hosts() {
			if other.Name() == h.Name() || other.Name() == now.Name() {
				continue
			}
			w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, other, false) })
			if err := w.setDrain(ctx, c, other, true); err != nil {
				return err
			}
		}
		if err := w.setDrain(ctx, c, now, true); err != nil {
			return err
		}
		if err := w.leave(ctx, c, now, h, m); err != nil {
			return fmt.Errorf("the Machine goes back to the host %s, which it was cut off from:\n%w", h.Name(), err)
		}
		if err := w.holds(ctx, m, "vm", 3); err != nil {
			return err
		}

		// Now no other host takes it. The host is lost again, and the VM waits for it.
		if err := h.Pause(ctx); err != nil {
			return err
		}
		if err := w.await(ctx, "the host "+h.Name()+" is Lost", func() error { return w.lost(ctx, c, h) }, w.in(c, "get host "+h.Name()+" -o yaml")); err != nil {
			return err
		}
		if err := h.Resume(ctx); err != nil {
			return err
		}
		if err := w.runs(ctx, m, 4); err != nil {
			return fmt.Errorf("only the host %s takes the Machine, and it is back:\n%w", h.Name(), err)
		}
		if m.Status.Host != h.Name() {
			return w.unexpected("the Machine is on "+h.Name()+" again, as the other hosts are drained", errors.New(machineLine(m)), 0)
		}
		return w.holds(ctx, m, "vm", 4)
	}, TwoHosts)

// grantIDs are the names that the grants of m's epoch have at their providers.
func (w *world) grantIDs(ctx context.Context, m *computev1alpha1.Machine) ([]string, error) {
	name := copyName(m.Name, m.Status.Epoch)
	va, na := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}
	if err := w.central.Get(ctx, w.key(name+"."+volumeName), va); err != nil {
		return nil, err
	}
	if err := w.central.Get(ctx, w.key(name+"."+interfaceName), na); err != nil {
		return nil, err
	}
	return []string{va.BackendAttachmentID(), na.BackendAttachmentID()}, nil
}

// holders are the parts of the providers that hold each of ids, a backend or a plugin.
func (w *world) holders(ctx context.Context, ids []string) (map[string][]string, error) {
	all, err := w.holdings(ctx)
	if err != nil {
		return nil, err
	}
	parts := map[string][]string{}
	for _, id := range ids {
		for _, h := range all {
			if slices.Contains(h.Attachments, id) {
				parts[id] = append(parts[id], h.Part)
			}
		}
	}
	return parts, nil
}

// onlyTheHost waits until only the lost host, which still runs the VM of the epoch that
// was cut off, has the grants old, which before held as well: the backends hold those of
// m's epoch instead.
func (w *world) onlyTheHost(ctx context.Context, m *computev1alpha1.Machine, lost *sim.Host, old []string, before map[string][]string) error {
	current, err := w.grantIDs(ctx, m)
	if err != nil {
		return err
	}
	for i, id := range old {
		if len(before[id]) == 0 {
			leaveOut(ctx, "not checked: who holds the attachment %s of the lost host, as its provider does not say so", id)
			continue
		}
		if err := w.await(ctx, fmt.Sprintf("while the lost host %s still runs the old VM, only that host has its attachment %s, and the backend has the new one %s", lost.Name(), id, current[i]), func() error {
			now, err := w.holders(ctx, []string{id, current[i]})
			if err != nil {
				return err
			}
			// Its backend and the plugin of its host before, only the latter now.
			if len(before[id]) != 2 || len(now[id]) != 1 || !slices.Contains(before[id], now[id][0]) || len(now[current[i]]) != 2 {
				return fmt.Errorf("the old one was with %q and is with %q, and the new one is with %q", before[id], now[id], now[current[i]])
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
