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

	"k8s.io/apimachinery/pkg/api/meta"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

const extraInterface = "eth1"

func (w *world) addsInterface(ctx context.Context, m *computev1alpha1.Machine) error {
	return w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) {
		s.Interfaces = append(s.Interfaces, computev1alpha1.MachineInterface{Name: extraInterface, Attachment: *w.network.DeepCopy()})
	})
}

func withoutInterface(s *computev1alpha1.MachineSpec) { s.Interfaces = s.Interfaces[:1] }

var interfaceWhileItRuns = scenario("interface-while-it-runs",
	"A VM that runs gets another interface. It runs on without it, and its Machine says that it cannot move live. Its host is drained, and it moves once, without its memory, and has the interface then. It gives the interface back: the card leaves the VM first, and then the interface the network. The Machine says nothing any more, and the next drain moves it live.",
	func(ctx context.Context, w *world) error {
		c, m, from, _, err := w.runsForDisks(ctx, "plugs")
		if err != nil {
			return err
		}
		if err := w.addsInterface(ctx, m); err != nil {
			return err
		}
		if err := w.devices(ctx, m, from, []string{volumeName, interfaceName}, []string{extraInterface}); err != nil {
			return err
		}
		if err := w.saysLiveMigratable(ctx, m, extraInterface); err != nil {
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
			return w.unexpected("the VM runs on another host, and did not come there live, as its guest lacked an interface", errors.New(line(x)), 0, w.in(c, "get machineinstances -o yaml"))
		}
		to := w.hostNamed(c, x.Spec.HostRef.Name)
		if err := w.devices(ctx, m, to, []string{volumeName, interfaceName, extraInterface}, nil); err != nil {
			return err
		}
		if err := errors.Join(w.saysLiveMigratable(ctx, m, ""), w.drained(ctx, c, from), w.undrain(ctx, c, from)); err != nil {
			return err
		}

		if err := w.givesBack(ctx, m, to, extraInterface, &runtimev1alpha1.NetworkAttachment{}, withoutInterface); err != nil {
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

var stuckInterface = scenario("stuck-interface",
	"A VM gave an interface up, but its guest keeps the card. After 10 seconds the interface is off the network all the same, and its grant is gone. The VM runs on, and its Machine says that it cannot move live. It is switched off and on: it starts again on its host, without the card, and nothing is left in the way of a live move.",
	func(ctx context.Context, w *world) error {
		c, m, h, _, err := w.runsForDisks(ctx, "sticks")
		if err != nil {
			return err
		}
		// The interface that it was made with: no other comes into a VM that runs.
		card, err := w.attachment(ctx, m, interfaceName)
		if err != nil {
			return err
		}
		// An unplug that does nothing is what the host sees of such a guest.
		w.atTheEnd(func(ctx context.Context) error { return h.DelaysCalls(ctx, "DetachInterface", false) })
		if err := h.DelaysCalls(ctx, "DetachInterface", true); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: a guest that does not let go of an interface, as the machine runtime is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		runsOn, err := w.watchRunning(ctx, c, w.run(m, 1))
		if err != nil {
			return err
		}
		look := w.inCentral("get machineinstances,networkattachments -o yaml")
		is := func(onNetwork bool) func() error {
			return func() error {
				have, err := h.Devices(ctx)
				if err != nil {
					return err
				}
				at, err := w.whereIs(ctx, h, card)
				if err != nil {
					return err
				}
				if !slices.Contains(have, card.id) || onNetwork && at.missing() != nil || !onNetwork && (at.backend || at.host) {
					return fmt.Errorf("the VM has %q; its backend has the interface: %t, and its host: %t", have, at.backend, at.host)
				}
				return nil
			}
		}
		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) { s.Interfaces = nil }); err != nil {
			return err
		}
		if err := w.stays(ctx, 5*time.Second, "the interface stays on the network for the guest to let go of the card", is(true), look); err != nil {
			return err
		}
		if err := w.await(ctx, "the interface is off the network, though the VM has the card", is(false), look); err != nil {
			return err
		}
		if err := w.saysLiveMigratable(ctx, m, interfaceName); err != nil {
			return err
		}
		if err := runsOn(); err != nil {
			return err
		}

		if err := w.power(ctx, m, computev1alpha1.PowerOff); err != nil {
			return err
		}
		if err := w.isAt(ctx, m, computev1alpha1.MachineStateStopped, 1); err != nil {
			return err
		}
		// No guest keeps the card any more.
		if err := h.DelaysCalls(ctx, "DetachInterface", false); err != nil {
			return err
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOn); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 1); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName}, nil); err != nil {
			return err
		}
		if have, err := h.Devices(ctx); err != nil || slices.Contains(have, card.id) {
			return w.unexpected("the VM starts without the card", fmt.Errorf("it has %q (%w)", have, err), 0, look)
		}
		return w.saysLiveMigratable(ctx, m, "")
	})

var networkChanges = scenario("network-changes",
	"The user names another network for the interface of a VM that runs. The VM keeps the one it has, and its Machine says that the new one comes with the next offline move. It moves live to another cell, and keeps the old one there too. It moves back offline, and has the new one.",
	func(ctx context.Context, w *world) error {
		if w.network.Ref != nil {
			leaveOut(ctx, "not checked: another network for an interface, as the networks are not simulated")
			return nil
		}
		network := func(name string) *computev1alpha1.TypedObjectReference {
			return &computev1alpha1.TypedObjectReference{APIGroup: "networks.example.com", Kind: "Network", Name: name}
		}
		if err := w.volume(ctx, "vm"); err != nil {
			return err
		}
		m := w.machine("vm", w.cells[:1], withVolume("vm"), func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.Ref = network("old") })
		if err := w.create(ctx, m); err != nil {
			return err
		}
		if err := w.liveNetwork(ctx); err != nil {
			return err
		}
		// has waits until the interface is on the network called name, and the Machine says
		// that it waits for another one, or not.
		has := func(name string, waits bool) error {
			return w.await(ctx, fmt.Sprintf("the interface is on the network %s, and the Machine says that another one waits: %t", name, waits), func() error {
				now, grant := &computev1alpha1.Machine{}, &runtimev1alpha1.NetworkAttachment{}
				if err := w.central.Get(ctx, w.key(m.Name), now); err != nil {
					return err
				}
				if err := w.central.Get(ctx, w.key(copyName(m.Name, now.Status.Epoch)+"."+interfaceName), grant); err != nil {
					return err
				}
				c := meta.FindStatusCondition(now.Status.Conditions, computev1alpha1.ConditionNetworkChangePending)
				if ref := grant.Spec.BackendRef; ref == nil || ref.Name != name || meta.IsStatusConditionTrue(now.Status.Conditions, computev1alpha1.ConditionNetworkChangePending) != waits {
					return fmt.Errorf("the grant %s names %+v; NetworkChangePending: %+v", grant.Name, ref, c)
				}
				return nil
			}, w.inCentral("get machines,networkattachments -o yaml"))
		}
		if err := has("old", false); err != nil {
			return err
		}
		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) { s.Interfaces[0].Attachment.Ref = network("new") }); err != nil {
			return err
		}
		if err := has("old", true); err != nil {
			return err
		}
		if err := errors.Join(w.moveTo(ctx, m, w.cells[1], computev1alpha1.MigrationModeLive), has("old", true)); err != nil {
			return err
		}
		return errors.Join(w.move(ctx, m, w.cells[0]), has("new", false))
	}, TwoCells, LiveNetwork)
