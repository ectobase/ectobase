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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/sim/wire"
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
	"A VM that runs gets another interface at once, although the first answer about it is lost. Its host is drained, and it moves live with both interfaces. It gives the new one back: the card leaves the VM first, and then the interface the network. The next drain moves it live too. All the while it is never stopped.",
	func(ctx context.Context, w *world) error {
		c, m, from, stops, err := w.runsForDisks(ctx, "plugs")
		if err != nil {
			return err
		}
		if err := from.LoseAnswers(ctx, "AttachInterface", 1); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: an interface whose first answer is lost, as the machine runtime is not simulated")
		} else if err != nil {
			return err
		}
		if err := errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, from, withExtraInterface, nil), w.saysLiveMigratable(ctx, m, "")); err != nil {
			return err
		}
		to, err := w.drainedLive(ctx, c, m, from, stops, withExtraInterface...)
		if err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, to, extraInterface, &runtimev1alpha1.NetworkAttachment{}, withoutInterface); err != nil {
			return err
		}
		if err := w.saysLiveMigratable(ctx, m, ""); err != nil {
			return err
		}
		_, err = w.drainedLive(ctx, c, m, to, stops, volumeName, interfaceName)
		return err
	}, TwoHosts)

var interfaceAgain = scenario("interface-again",
	"A VM that runs gets another interface, gives it back, and gets one with the same name again, twice. It has each at once. Its host is drained, and it moves live with it. It is never stopped.",
	func(ctx context.Context, w *world) error {
		c, m, from, stops, err := w.runsForDisks(ctx, "again")
		if err != nil {
			return err
		}
		if err := errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, from, withExtraInterface, nil)); err != nil {
			return err
		}
		for range 2 {
			if err := w.interfaceComesBack(ctx, m, from); err != nil {
				return err
			}
		}
		to, err := w.drainedLive(ctx, c, m, from, stops, withExtraInterface...)
		if err != nil {
			return err
		}
		if err := w.interfaceComesBack(ctx, m, to); err != nil {
			return fmt.Errorf("the VM moved live:\n%w", err)
		}
		return nil
	}, TwoHosts)

var interfaceWhileDrained = scenario("interface-while-drained",
	"A new interface is on its way to a VM. The user takes it away, and adds it again, and then the host is drained. The VM runs on until the new one has arrived, and moves live with it. The call for the first one arrives late, and changes nothing. On the next host an interface is on its way again as that is drained. The user takes it away, and the VM moves live without it. The VM is never stopped.",
	func(ctx context.Context, w *world) error {
		c, m, from, stops, err := w.runsForDisks(ctx, "awaits-card")
		if err != nil {
			return err
		}
		if err := w.delays(ctx, from, "AttachInterface"); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: an interface that takes long to arrive, as the machine runtime is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		onItsWay := func(h *sim.Host) error {
			return errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, h, []string{volumeName, interfaceName}, []string{extraInterface}), w.unresolved(ctx, c, h, "AttachInterface"))
		}
		drains := func(h *sim.Host) error {
			w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, h, false) })
			if err := w.setDrain(ctx, c, h, true); err != nil {
				return err
			}
			return w.staysOn(ctx, c, m, h, "its interface is on its way")
		}
		if err := onItsWay(from); err != nil {
			return err
		}
		first, err := w.attachment(ctx, m, extraInterface)
		if err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, from, extraInterface, &runtimev1alpha1.NetworkAttachment{}, withoutInterface); err != nil {
			return fmt.Errorf("the interface is taken away before the VM had it:\n%w", err)
		}
		if err := onItsWay(from); err != nil {
			return fmt.Errorf("the interface is added again:\n%w", err)
		}
		if err := errors.Join(drains(from), from.DelaysCalls(ctx, "AttachInterface", false)); err != nil {
			return err
		}
		to, err := w.drainedLive(ctx, c, m, from, stops, withExtraInterface...)
		if err != nil {
			return err
		}
		for _, h := range []*sim.Host{from, to} {
			if at, err := w.whereIs(ctx, h, first); err != nil {
				return err
			} else if at.vm || at.host || at.backend {
				return w.unexpected("nobody has the first interface any more", fmt.Errorf("%s: %+v", h.Name(), at), 0)
			}
		}

		if err := w.givesBack(ctx, m, to, extraInterface, &runtimev1alpha1.NetworkAttachment{}, withoutInterface); err != nil {
			return err
		}
		if err := errors.Join(w.delays(ctx, to, "AttachInterface"), onItsWay(to), drains(to)); err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, to, extraInterface, &runtimev1alpha1.NetworkAttachment{}, withoutInterface); err != nil {
			return fmt.Errorf("the interface is taken away while the host %s is drained:\n%w", to.Name(), err)
		}
		_, err = w.drainedLive(ctx, c, m, to, stops, volumeName, interfaceName)
		return err
	}, TwoHosts)

var interfaceRestart = scenario("interface-restart",
	"The computelet of a host crashes while it gives a running VM another interface: before the first call for it, then after one, and at last while the runtime has not answered. Each time it starts again, and the VM gets the interface, or loses the one that was taken away. The VM is never stopped.",
	func(ctx context.Context, w *world) error {
		c, m, h, stops, err := w.runsForDisks(ctx, "restarts")
		if err != nil {
			return err
		}
		w.returnAtTheEnd(c, h)
		// crashes has the computelet crash at point in what change asks for.
		crashes := func(point sim.CrashPoint, change func() error) error {
			if err := errors.Join(h.CrashAt(ctx, point), change()); err != nil {
				return err
			}
			crash, cancel := context.WithTimeoutCause(ctx, w.patience, errors.New("it made no call to a provider"))
			defer cancel()
			return h.Start(crash)
		}
		for _, point := range []sim.CrashPoint{sim.CrashBeforeCall, sim.CrashAfterCall} {
			if err := errors.Join(crashes(point, func() error { return w.addsInterface(ctx, m) }), w.devices(ctx, m, h, withExtraInterface, nil), w.unresolved(ctx, c, h)); err != nil {
				return fmt.Errorf("a crash %s for a new interface:\n%w", point, err)
			}
			card, err := w.attachment(ctx, m, extraInterface)
			if err != nil {
				return err
			}
			if err := crashes(point, func() error { return w.edit(ctx, m, withoutInterface) }); err != nil {
				return err
			}
			if err := w.await(ctx, "nobody has the interface any more", func() error {
				if at, err := w.whereIs(ctx, h, card); err != nil || at.vm || at.host || at.backend {
					return fmt.Errorf("%+v (%w)", at, err)
				}
				return nil
			}, w.inCentral("get machineinstances,networkattachments -o yaml")); err != nil {
				return fmt.Errorf("a crash %s for one that is taken away:\n%w", point, err)
			}
		}

		if err := w.delays(ctx, h, "AttachInterface"); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: a restart while the machine runtime does not answer, as it is not simulated")
			return w.neverStopped(stops, w.run(m, 1))
		} else if err != nil {
			return err
		}
		if err := errors.Join(w.addsInterface(ctx, m), w.unresolved(ctx, c, h, "AttachInterface")); err != nil {
			return err
		}
		if err := errors.Join(h.Kill(ctx), h.DelaysCalls(ctx, "AttachInterface", false), h.Start(ctx)); err != nil {
			return err
		}
		if err := errors.Join(w.devices(ctx, m, h, withExtraInterface, nil), w.unresolved(ctx, c, h)); err != nil {
			return fmt.Errorf("the call arrived while the computelet was down:\n%w", err)
		}
		return w.neverStopped(stops, w.run(m, 1))
	})

var interfaceHostLost = withLoss("interface-host-lost",
	"A VM got an interface back under its name, and its host does not know whether the VM has the card, as the runtime has not answered. Then the host is lost. The VM is cut off from both interfaces, and runs on another host, with both. The host returns, the late call arrives, and nothing is left there. The VM can still give the interface back and get it again.",
	func(ctx context.Context, w *world) error {
		c, m, lost, _, err := w.runsForDisks(ctx, "loses")
		if err != nil {
			return err
		}
		w.returnAtTheEnd(c, lost)
		if err := errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, lost, withExtraInterface, nil)); err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, lost, extraInterface, &runtimev1alpha1.NetworkAttachment{}, withoutInterface); err != nil {
			return err
		}
		if err = w.delays(ctx, lost, "AttachInterface"); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: a call for the interface that has no answer, as the machine runtime is not simulated")
			err = errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, lost, withExtraInterface, nil))
		} else if err == nil {
			err = errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, lost, []string{volumeName, interfaceName}, []string{extraInterface}), w.unresolved(ctx, c, lost, "AttachInterface"))
		}
		if err != nil {
			return err
		}
		if err := lost.Kill(ctx); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 2); err != nil {
			return fmt.Errorf("the host %s is lost:\n%w", lost.Name(), err)
		}
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		to := w.hostNamed(c, x.Spec.HostRef.Name)
		if to == nil || to.Name() == lost.Name() {
			return w.unexpected("the VM runs on another host", errors.New(line(x)), 0)
		}
		if err := w.devices(ctx, m, to, withExtraInterface, nil); err != nil {
			return err
		}
		if err := lost.DelaysCalls(ctx, "AttachInterface", false); err != nil && !errors.Is(err, sim.ErrExternal) {
			return err
		}
		if err := errors.Join(w.returnHost(ctx, c, lost), w.nothingOf(ctx, w.run(m, 1), c)); err != nil {
			return err
		}
		if have, err := lost.Devices(ctx); err != nil || len(have) > 0 {
			return w.unexpected("the host that was lost has no VM any more", fmt.Errorf("devices %q (%w)", have, err), 0)
		}
		return w.interfaceComesBack(ctx, m, to)
	}, TwoHosts)

// withExtraInterface is what a VM of runsForDisks has once it got the extra interface.
var withExtraInterface = []string{volumeName, interfaceName, extraInterface}

// interfaceComesBack takes the extra interface from m, whose VM runs on h, and adds it again.
func (w *world) interfaceComesBack(ctx context.Context, m *computev1alpha1.Machine, h *sim.Host) error {
	if err := w.givesBack(ctx, m, h, extraInterface, &runtimev1alpha1.NetworkAttachment{}, withoutInterface); err != nil {
		return err
	}
	if err := errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, h, withExtraInterface, nil)); err != nil {
		return fmt.Errorf("the interface comes back:\n%w", err)
	}
	return nil
}

var stuckInterface = scenario("stuck-interface",
	"A VM gave an interface up, but its guest keeps the card. After 10 seconds the interface is off the network all the same, and its grant is gone. The VM runs on, and its Machine says that it cannot move live. It is switched off and on: it starts again on its host, without the card, and nothing is left in the way of a live move.",
	func(ctx context.Context, w *world) error {
		c, m, h, _, err := w.runsForDisks(ctx, "sticks")
		if err != nil {
			return err
		}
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

var lastInterfaceSlot = scenario("last-interface-slot",
	"The network of a host takes two interfaces there. A VM that runs has one of them, and gets the other. The host counts both as the VM's, and nothing else, so it is not overcommitted. The VM is switched off and on, and starts again on its host with both.",
	func(ctx context.Context, w *world) error {
		if w.network.ClassName != sim.NetworkClass {
			leaveOut(ctx, "not checked: the last interface that a host takes, as the network is not simulated")
			return nil
		}
		c, m, h, _, err := w.runsForDisks(ctx, "fills")
		if err != nil {
			return err
		}
		look := w.in(c, "get host,hostallocation "+h.Name()+" -o yaml")
		// counts is an error unless the host takes two interfaces, and has n in use, all of
		// them the VM's.
		counts := func(n int) func() error {
			return func() error {
				rec := &runtimev1alpha1.HostAllocation{}
				if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, rec); err != nil {
					return err
				}
				used := 0
				for _, e := range rec.Spec.Entries {
					used += len(e.Interfaces)
				}
				over := meta.FindStatusCondition(rec.Status.Conditions, runtimev1alpha1.ConditionOvercommitted)
				if takes := rec.Spec.Capacity.NICs[wire.NetworkPlugin]; takes != 2 || used != n || len(rec.Spec.ForeignUsage.NICs) > 0 || over == nil || over.Status != metav1.ConditionFalse {
					return fmt.Errorf("it takes %d, its VMs have %d, and nobody's are %v; Overcommitted: %+v", takes, used, rec.Spec.ForeignUsage.NICs, over)
				}
				return nil
			}
		}
		w.atTheEnd(func(ctx context.Context) error { return h.TakesInterfaces(ctx, 0) })
		if err := h.TakesInterfaces(ctx, 2); err != nil {
			return err
		}
		if err := w.await(ctx, "the host "+h.Name()+" takes two interfaces, and has one", counts(1), look); err != nil {
			return err
		}
		if err := errors.Join(w.addsInterface(ctx, m), w.devices(ctx, m, h, withExtraInterface, nil)); err != nil {
			return err
		}
		// The host reports what it has only after the VM got the interface.
		if err := w.stays(ctx, 5*time.Second, "the host "+h.Name()+" has two interfaces, both of the VM", counts(2), look); err != nil {
			return err
		}

		if err := errors.Join(w.power(ctx, m, computev1alpha1.PowerOff), w.isAt(ctx, m, computev1alpha1.MachineStateStopped, 1)); err != nil {
			return err
		}
		if err := errors.Join(w.power(ctx, m, computev1alpha1.PowerOn), w.runsAt(ctx, m, 1), w.devices(ctx, m, h, withExtraInterface, nil)); err != nil {
			return fmt.Errorf("the VM was switched off and on:\n%w", err)
		}
		return w.stays(ctx, 5*time.Second, "the host "+h.Name()+" has two interfaces, both of the VM", counts(2), look)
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
