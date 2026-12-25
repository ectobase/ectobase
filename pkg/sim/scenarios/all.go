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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// scenario is a Scenario whose steps run in a world. All of its Machines
// have an interface, so all need the host fencing that the network's class
// asks for.
func scenario(name, about string, steps func(context.Context, *world) error, needs ...Need) Scenario {
	return Scenario{Name: name, About: about, Needs: append(needs, HostFencing),
		Run: func(ctx context.Context, env *sim.Env, f Fixture) error { return inWorld(ctx, env, f, false, steps) }}
}

// withLoss is a scenario that loses a host or a cell: Fences and blocks belong to it.
// In any other the check after it fails for one.
func withLoss(name, about string, steps func(context.Context, *world) error, needs ...Need) Scenario {
	s := scenario(name, about, steps, needs...)
	s.Loss = true
	s.Run = func(ctx context.Context, env *sim.Env, f Fixture) error { return inWorld(ctx, env, f, true, steps) }
	return s
}

func quantity(n int64) *resource.Quantity { return resource.NewQuantity(n, resource.DecimalSI) }

var placement = scenario("placement",
	"Machines run in the cell that they select, on hosts with room; one without a place says why and waits.",
	func(ctx context.Context, w *world) error {
		first := w.cells[0]
		half, err := w.more(ctx, first, false)
		if err != nil {
			return err
		}
		big, err := w.class(ctx, "big", half, "")
		if err != nil {
			return err
		}
		// One for each host: two of them do not fit on one.
		var machines []*computev1alpha1.Machine
		for _, c := range w.cells {
			for i := range c.Hosts() {
				m := w.machine(fmt.Sprintf("%s-%d", c.Name(), i), []*cell{c}, ofClass(big))
				if err := w.central.Create(ctx, m); err != nil {
					return err
				}
				machines = append(machines, m)
			}
		}
		on := map[string]string{}
		for _, m := range machines {
			if err := w.runs(ctx, m, 1); err != nil {
				return err
			}
			c, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			if want := m.Spec.CellSelector.MatchExpressions[0].Values[0]; c.Name() != want {
				return w.unexpected(fmt.Sprintf("the Machine %s runs in %s, which it selects", m.Name, want), errors.New("it runs in "+c.Name()), 0,
					w.inCentral("get machineinstances -o yaml"), "the cell scheduler of central")
			}
			if other, taken := on[h.Name()]; taken {
				return w.unexpected("no two Machines are on a host that has room for one", fmt.Errorf("%s and %s are on %s", other, m.Name, h.Name()), 0,
					w.in(c, "get hostallocation "+h.Name()+" -o yaml"), "the host scheduler of the cell")
			}
			on[h.Name()] = m.Name
		}

		late := w.machine("late", []*cell{first}, ofClass(big))
		if err := w.central.Create(ctx, late); err != nil {
			return err
		}
		if err := w.unplaced(ctx, late); err != nil {
			return err
		}
		if err := w.central.Delete(ctx, machines[0]); err != nil {
			return err
		}
		if err := w.runs(ctx, late, 1); err != nil {
			return fmt.Errorf("after a Machine made room:\n%w", err)
		}

		more, err := w.more(ctx, first, true)
		if err != nil {
			return err
		}
		huge, err := w.class(ctx, "huge", more, "")
		if err != nil {
			return err
		}
		never := w.machine("never", w.cells, ofClass(huge))
		if err := w.central.Create(ctx, never); err != nil {
			return err
		}
		return w.unplaced(ctx, never)
	})

// unplaced waits until central or the cell says why m has no place.
func (w *world) unplaced(ctx context.Context, m *computev1alpha1.Machine) error {
	return w.await(ctx, fmt.Sprintf("the Machine %s has no host, and its MachineInstance says why (Scheduled or HostScheduled is False)", m.Name), func() error {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := w.central.Get(ctx, w.key(copyName(m.Name, 1)), inst); err != nil {
			return err
		}
		for _, t := range []string{runtimev1alpha1.ConditionScheduled, runtimev1alpha1.ConditionHostScheduled} {
			c := meta.FindStatusCondition(inst.Status.Conditions, t)
			if c != nil && c.Status == metav1.ConditionFalse && c.Message != "" && inst.Status.Host == "" {
				return nil
			}
		}
		return errors.New(line(inst))
	}, w.inCentral("get machineinstance "+copyName(m.Name, 1)+" -o yaml"))
}

var lifecycle = scenario("lifecycle",
	"A Machine is created, powered off and on and deleted; its grants and its volume follow, also when an answer is lost or the computelet crashes in the middle.",
	func(ctx context.Context, w *world) error {
		if err := w.volume(ctx, "disk"); err != nil {
			return err
		}
		first := w.machine("first", w.cells, withVolume("disk"))
		if err := w.create(ctx, first); err != nil {
			return err
		}
		if err := w.holds(ctx, first, "disk", 1); err != nil {
			return err
		}
		c, h, err := w.cellOf(ctx, first)
		if err != nil {
			return err
		}

		// The runtime powers off, and its answer is lost.
		if err := h.LoseAnswers(ctx, "UpdatePower", 1); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "a lost answer of the machine runtime: %v", err)
		} else if err != nil {
			return err
		}
		if err := w.power(ctx, first, computev1alpha1.PowerOff); err != nil {
			return err
		}
		if err := w.reaches(ctx, first, computev1alpha1.MachineStateStopped, 1); err != nil {
			return err
		}

		// The computelet crashes after the runtime powered on, and starts
		// with a journal that does not say how the call ended.
		w.atTheEnd(func(ctx context.Context) error { return errors.Join(h.Kill(ctx), h.Start(ctx)) })
		if err := h.CrashAt(ctx, sim.CrashAfterCall); err != nil {
			return err
		}
		if err := w.power(ctx, first, computev1alpha1.PowerOn); err != nil {
			return err
		}
		crash, cancel := context.WithTimeoutCause(ctx, w.patience, errors.New("it made no call to a provider"))
		defer cancel()
		if err := h.Start(crash); err != nil {
			return w.unexpected("the computelet of "+h.Name()+" powers the Machine on", err, w.patience, w.in(c, "get machineinstances -o yaml"))
		}
		restarted := time.Now()
		if err := w.inventory(ctx, c, h.Name(), "the computelet of "+h.Name()+" found out how the call ended that it crashed in", restarted,
			func(i *runtimev1alpha1.HostInventory) bool { return len(i.UnresolvedOperations) == 0 && i.Machines > 0 }); err != nil {
			return err
		}
		if err := w.runs(ctx, first, 1); err != nil {
			return err
		}
		if first.Status.Host != h.Name() {
			return w.unexpected("the Machine is still on "+h.Name(), errors.New(machineLine(first)), 0)
		}

		// Another Machine gets the volume, at the volume's next epoch.
		second := w.machine("second", w.cells, withVolume("disk"))
		if err := w.central.Create(ctx, second); err != nil {
			return err
		}
		if err := w.await(ctx, "the Machine second waits, because the first has the Volume (VolumesReady is VolumeInUse)", func() error {
			if err := w.central.Get(ctx, w.key(second.Name), second); err != nil {
				return err
			}
			if v := meta.FindStatusCondition(second.Status.Conditions, computev1alpha1.ConditionVolumesReady); v == nil || v.Reason != computev1alpha1.ReasonVolumeInUse {
				return errors.New(machineLine(second))
			}
			return nil
		}, w.inCentral("get machine second -o yaml")); err != nil {
			return err
		}
		if err := w.central.Delete(ctx, first); err != nil {
			return err
		}
		if err := w.runs(ctx, second, 1); err != nil {
			return fmt.Errorf("after the first Machine was deleted:\n%w", err)
		}
		if err := w.holds(ctx, second, "disk", 2); err != nil {
			return err
		}
		return w.await(ctx, "nothing is left of the Machine first", func() error {
			return errors.Join(
				isGone(ctx, w.central, w.key("first"), &computev1alpha1.Machine{}),
				isGone(ctx, w.central, w.key("first.e1"), &runtimev1alpha1.MachineInstance{}),
				isGone(ctx, w.central, w.key("first.e1."+volumeName), &runtimev1alpha1.VolumeAttachment{}),
				isGone(ctx, w.central, w.key("first.e1."+interfaceName), &runtimev1alpha1.NetworkAttachment{}))
		}, w.inCentral("get machines,machineinstances,volumeattachments,networkattachments -o yaml"))
	})

var providerIndependence = scenario("provider-independence",
	"While the controller of one provider is stopped, only the new Machines that need it wait, and they say so; the others start, and what runs runs on.",
	func(ctx context.Context, w *world) error {
		if err := w.volume(ctx, "disk"); err != nil {
			return err
		}
		for _, v := range []string{"later", "meanwhile"} {
			if err := w.volume(ctx, v); err != nil {
				return err
			}
		}
		before := w.machine("before", w.cells, withVolume("disk"))
		if err := w.create(ctx, before); err != nil {
			return err
		}

		// One of the two has to be simulated, to be stopped.
		provider, needs, does := "", w.machine("needs-it", w.cells), w.machine("does-without", w.cells, withoutNetwork, withVolume("meanwhile"))
		class := &networkingv1alpha1.NetworkAttachmentClass{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, class); err != nil {
			return err
		}
		provider = class.Spec.Plugin
		w.atTheEnd(func(ctx context.Context) error {
			if err := w.env.Provider(provider).Start(ctx); !errors.Is(err, sim.ErrExternal) {
				return err
			}
			return nil
		})
		err := w.env.Provider(provider).Stop(ctx)
		if errors.Is(err, sim.ErrExternal) {
			vol := &storagev1alpha1.Volume{}
			if err := w.central.Get(ctx, w.key("disk"), vol); err != nil {
				return err
			}
			provider = vol.Status.VolumePoolRef.Name
			needs, does = w.machine("needs-it", w.cells, withoutNetwork, withVolume("later")), w.machine("does-without", w.cells)
			if err = w.env.Provider(provider).Stop(ctx); errors.Is(err, sim.ErrExternal) {
				return &unmet{SimulatedProvider, Skipped, "neither the network nor the storage provider is simulated, so none can be stopped"}
			}
		}
		if err != nil {
			return err
		}

		if err := w.central.Create(ctx, needs); err != nil {
			return err
		}
		waits := []string{computev1alpha1.ReasonNoProvider, computev1alpha1.ReasonProviderUnavailable, runtimev1alpha1.ReasonProviderIneligible}
		if err := w.await(ctx, fmt.Sprintf("the Machine needs-it does not run, and says that its provider %s is missing (one of %v)", provider, waits), func() error {
			if err := w.central.Get(ctx, w.key(needs.Name), needs); err != nil {
				return err
			}
			for _, c := range needs.Status.Conditions {
				if needs.Status.State != computev1alpha1.MachineStateRunning && c.Status == metav1.ConditionFalse && slices.Contains(waits, c.Reason) {
					return nil
				}
			}
			return errors.New(machineLine(needs))
		}, w.inCentral("get machine needs-it -o yaml")); err != nil {
			return err
		}
		// Only now: until its Lease expires, everybody takes the provider for
		// alive, and it blocks nobody.
		if err := w.missing(ctx, provider); err != nil {
			return err
		}
		if err := w.create(ctx, does); err != nil {
			return fmt.Errorf("the provider %s is stopped, which this Machine does not need:\n%w", provider, err)
		}
		if err := w.central.Get(ctx, w.key(before.Name), before); err != nil {
			return err
		}
		if before.Status.State != computev1alpha1.MachineStateRunning || before.Status.Epoch != 1 {
			return w.unexpected("the Machine before, which ran when its provider stopped, runs on", errors.New(machineLine(before)), 0, w.inCentral("get machine before -o yaml"))
		}

		if err := w.env.Provider(provider).Start(ctx); err != nil {
			return err
		}
		if err := w.runs(ctx, needs, 1); err != nil {
			return fmt.Errorf("after the provider %s started again:\n%w", provider, err)
		}
		return nil
	}, SimulatedProvider)

// alwaysRecovers is the class whose Machines central recovers by itself.
func (w *world) alwaysRecovers(ctx context.Context) (string, error) {
	return w.class(ctx, "recovers", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: resource.MustParse("1Gi")},
		computev1alpha1.RecoveryPolicyFenceAndRecover)
}

var hostLoss = withLoss("host-loss",
	"After the loss of a host, a Machine's old epoch is fenced before it runs on another host with its volume; the host returns, and what was left on it is removed.",
	func(ctx context.Context, w *world) error {
		class, err := w.alwaysRecovers(ctx)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "disk"); err != nil {
			return err
		}
		order, err := w.record(ctx)
		if err != nil {
			return err
		}
		m := w.machine("stateful", w.cells[:1], withVolume("disk"), ofClass(class))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		c, lost, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, lost) })

		// The host is lost at the moment when it has a reservation for
		// another Machine, which does not run there yet.
		var hit bool
		var elsewhere []*computev1alpha1.Machine
		var reserved *computev1alpha1.Machine
		for i := range 4 * len(c.Hosts()) {
			reserved = w.machine(fmt.Sprintf("reserved-%d", i), w.cells[:1], ofClass(class))
			wait, err := w.on(ctx, c.api, &runtimev1alpha1.HostAllocationList{}, "a host of "+c.Name()+" has a reservation for the Machine "+reserved.Name,
				func(o client.Object) bool { return w.entry(o, reserved.Name) != nil },
				func(o client.Object) error {
					if hit = o.GetName() == lost.Name(); hit {
						return lost.Kill(ctx)
					}
					return nil
				})
			if err != nil {
				return err
			}
			if err := w.central.Create(ctx, reserved); err != nil {
				return err
			}
			if err := wait(); err != nil {
				return err
			}
			if hit {
				break
			}
			elsewhere = append(elsewhere, reserved)
		}
		if !hit {
			leaveOut(ctx, "the loss at the moment of a reservation: the cell reserved nothing on %s", lost.Name())
			elsewhere = elsewhere[:len(elsewhere)-1] // the last one is looked at below
			if err := lost.Kill(ctx); err != nil {
				return err
			}
		}
		// They take the room that the recovered ones need.
		if err := w.remove(ctx, elsewhere...); err != nil {
			return err
		}

		if err := w.recovered(ctx, m, "disk", runtimev1alpha1.FenceReasonHostLost); err != nil {
			return fmt.Errorf("after the loss of the host %s:\n%w", lost.Name(), err)
		}
		if err := w.fencedFirst(ctx, order, m.Name); err != nil {
			return err
		}
		// This one may never have been bound to the lost host: then it
		// needs no other epoch.
		if err := w.await(ctx, "the Machine "+reserved.Name+" runs on another host than "+lost.Name(), func() error {
			if err := w.central.Get(ctx, w.key(reserved.Name), reserved); err != nil {
				return err
			}
			if s := reserved.Status; s.State != computev1alpha1.MachineStateRunning || s.Host == "" || s.Host == lost.Name() {
				return errors.New(machineLine(reserved))
			}
			return nil
		}, w.inCentral("get machine "+reserved.Name+" -o yaml")); err != nil {
			return err
		}
		if m.Status.Host == lost.Name() {
			return w.unexpected("the Machine is on another host than "+lost.Name(), errors.New(machineLine(m)), 0)
		}

		returned := time.Now()
		if err := w.returnHost(ctx, c, lost); err != nil {
			return err
		}
		if err := w.inventory(ctx, c, lost.Name(), "the returned host "+lost.Name()+" removed the machines of the epochs that were fenced", returned,
			func(i *runtimev1alpha1.HostInventory) bool { return i.Machines == 0 && len(i.ForeignAttachments) == 0 }); err != nil {
			return err
		}
		if err := w.await(ctx, "the grants of the lost epoch are gone", func() error {
			return errors.Join(
				isGone(ctx, w.central, w.key(m.Name+".e1."+volumeName), &runtimev1alpha1.VolumeAttachment{}),
				isGone(ctx, w.central, w.key(m.Name+".e1."+interfaceName), &runtimev1alpha1.NetworkAttachment{}),
				isGone(ctx, w.central, w.key(m.Name+".e1"), &runtimev1alpha1.MachineInstance{}))
		}, w.inCentral("get machineinstances,volumeattachments,networkattachments -o yaml")); err != nil {
			return err
		}
		return w.runs(ctx, m, 2)
	}, TwoHosts)

var centralDisconnection = withLoss("central-disconnection",
	"Central stops as soon as it began to recover a Machine. VMs run on, the cell's authority runs out and it starts nothing, also not on a host that rebooted; once central is back, the VM of that host starts afresh at a new epoch, and the recovery goes on.",
	func(ctx context.Context, w *world) error {
		class, err := w.alwaysRecovers(ctx)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "disk"); err != nil {
			return err
		}
		m := w.machine("recovers", w.cells[:1], withVolume("disk"), ofClass(class))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		c, lost, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, lost) })
		w.atTheEnd(w.env.Central().Start)

		// Another VM, on a host that is not lost.
		var steady *computev1alpha1.Machine
		var h *sim.Host
		var onLost []*computev1alpha1.Machine
		for i := 0; h == nil || h.Name() == lost.Name(); i++ {
			if i == 4*len(c.Hosts()) {
				return w.unexpected("the cell "+c.Name()+" uses another host than "+lost.Name(), fmt.Errorf("it placed %d Machines there", i+1), 0)
			}
			steady = w.machine(fmt.Sprintf("steady-%d", i), []*cell{c}, ofClass(class))
			if err := w.create(ctx, steady); err != nil {
				return err
			}
			if _, h, err = w.cellOf(ctx, steady); err != nil {
				return err
			}
			if h.Name() == lost.Name() {
				onLost = append(onLost, steady)
			}
		}
		// They would need room on the one host that is left.
		if err := w.remove(ctx, onLost...); err != nil {
			return err
		}
		first := copyName(steady.Name, 1)

		// One outage for all of it: after two, those who watch central wait
		// up to two minutes before they look again (see patience).
		fence := copyName(m.Name, 1)
		wait, err := w.on(ctx, w.central, &runtimev1alpha1.FenceList{}, "central fences the lost epoch of the Machine "+m.Name,
			func(o client.Object) bool { return o.GetNamespace() == w.ns && o.GetName() == fence },
			func(client.Object) error { return w.env.Central().Stop(ctx) })
		if err != nil {
			return err
		}
		if err := lost.Kill(ctx); err != nil {
			return err
		}
		if err := wait(); err != nil {
			return err
		}
		if err := w.authority(ctx, c, "without central, the authority of "+c.Name()+" to start Machines runs out", func(a *runtimev1alpha1.CellAuthority) bool {
			return a.ValidUntil != nil && !a.ValidUntil.After(time.Now())
		}); err != nil {
			return err
		}
		if err := w.inventory(ctx, c, h.Name(), "without central and without authority, the VM on "+h.Name()+" runs on", time.Now(),
			func(i *runtimev1alpha1.HostInventory) bool { return i.Machines == 1 }); err != nil {
			return err
		}
		if err := w.copyIn(ctx, c, first, "is Running", running); err != nil {
			return err
		}

		// The host loses its VM. That one is over and never starts again: a host has a
		// new generation after each boot, and what was bound to an earlier one may only
		// be let go of, since a provider may have blocked it (M5 contracts, 13.17). So
		// the copy is Terminated, and not waiting for the authority to start: this is
		// no loss of the recovery, which starts the VM from its volumes at a new
		// epoch. Only central can give that one, and does once it is back.
		epoch, rebooted := int64(1), time.Now()
		if err := h.Reboot(ctx); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "a VM whose host rebooted while central is away: %v", err)
		} else if err != nil {
			return err
		} else {
			epoch = 2
			if err := w.copyIn(ctx, c, first, "is Terminated: its host has a new generation since it rebooted", func(i *runtimev1alpha1.MachineInstance) bool {
				return i.Status.State == runtimev1alpha1.InstanceStateTerminated
			}); err != nil {
				return err
			}
			none := func(i *runtimev1alpha1.HostInventory) bool { return i.Machines == 0 }
			for range 3 { // looks one after the other: it stays so
				if err := w.inventory(ctx, c, h.Name(), "without authority, the rebooted host "+h.Name()+" has no VM", rebooted, none); err != nil {
					return err
				}
				rebooted = time.Now()
			}
			// And had none in between.
			if runs, err := h.Runs(ctx); err != nil {
				return err
			} else if len(runs) > 0 {
				return w.unexpected("without authority, nothing starts on the rebooted host "+h.Name(), fmt.Errorf("its runtime was asked to run %+v", runs), 0)
			}
		}

		if err := w.env.Central().Start(ctx); err != nil {
			return err
		}
		if err := w.runs(ctx, steady, epoch); err != nil {
			return fmt.Errorf("central is back:\n%w", err)
		}
		if err := w.recovered(ctx, m, "disk", runtimev1alpha1.FenceReasonHostLost); err != nil {
			return fmt.Errorf("central was stopped while it recovered the Machine:\n%w", err)
		}
		if err := w.create(ctx, w.machine("new", []*cell{c}, ofClass(class))); err != nil {
			return fmt.Errorf("a new Machine, after central is back:\n%w", err)
		}
		if epoch == 1 {
			return w.runs(ctx, steady, 1)
		}
		// To the end, nothing asked for the VM of before the reboot.
		runs, err := h.Runs(ctx)
		if err != nil {
			return err
		}
		if slices.Contains(runs, sim.Run{Machine: steady.UID, Epoch: 1}) || !slices.Contains(runs, sim.Run{Machine: steady.UID, Epoch: 2}) {
			return w.unexpected("since it rebooted, the host "+h.Name()+" ran the Machine "+steady.Name+" at epoch 2 and never at epoch 1", fmt.Errorf("its runtime was asked to run %+v", runs), 0)
		}
		return nil
	}, TwoHosts)

var cellLoss = withLoss("cell-loss",
	"A cell that is cut off is lost, and stays lost when it is back. Its Machines move only after an operator confirmed that nothing of it runs any more, and it starts nothing until it is readmitted. A Machine that may run nowhere else starts there again then.",
	func(ctx context.Context, w *world) error {
		class, err := w.alwaysRecovers(ctx)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "disk"); err != nil {
			return err
		}
		order, err := w.record(ctx)
		if err != nil {
			return err
		}
		moves := w.machine("moves", w.cells, withVolume("disk"), ofClass(class))
		if err := w.create(ctx, moves); err != nil {
			return err
		}
		c, _, err := w.cellOf(ctx, moves)
		if err != nil {
			return err
		}
		others := slices.DeleteFunc(slices.Clone(w.cells), func(o *cell) bool { return o == c })
		stays := w.machine("stays", []*cell{c}, ofClass(class))
		if err := w.create(ctx, stays); err != nil {
			return err
		}

		w.atTheEnd(func(ctx context.Context) error { return w.readmit(ctx, c) })
		if err := c.Disconnect(ctx); err != nil {
			return err
		}
		if err := w.create(ctx, w.machine("elsewhere", others, ofClass(class))); err != nil {
			return fmt.Errorf("the cell %s is cut off, which this Machine does not need:\n%w", c.Name(), err)
		}
		loss, cc := "", &computev1alpha1.ComputeCell{}
		if err := w.await(ctx, "central declares the cell "+c.Name()+" lost, and the Machine moves waits for the operator (Recovery is AwaitingExclusion)", func() error {
			if err := w.central.Get(ctx, client.ObjectKey{Name: c.Name()}, cc); err != nil {
				return err
			}
			if loss = computev1alpha1.LossID(cc); loss == "" {
				return errors.New(conditions(cc.Status.Conditions))
			}
			if err := w.central.Get(ctx, w.key(moves.Name), moves); err != nil {
				return err
			}
			if r := meta.FindStatusCondition(moves.Status.Conditions, computev1alpha1.ConditionRecovery); r == nil || r.Reason != computev1alpha1.ReasonAwaitingExclusion {
				return errors.New(machineLine(moves))
			}
			return nil
		}, w.inCentral("get computecell "+c.Name()+" -o yaml")); err != nil {
			return err
		}
		waits := func() error {
			for _, m := range []*computev1alpha1.Machine{moves, stays} {
				err := w.central.Get(ctx, w.key(m.Name), m)
				if err == nil {
					err = isGone(ctx, w.central, w.key(copyName(m.Name, 1)), &runtimev1alpha1.Fence{})
				}
				if err != nil || m.Status.Epoch != 1 {
					return w.unexpected("nothing is recovered before the operator confirms that nothing of the lost cell runs", errors.Join(err, errors.New(machineLine(m))), 0,
						w.inCentral("get fences,machines -o yaml"))
				}
			}
			return nil
		}
		if err := waits(); err != nil {
			return err
		}
		if err := w.copyIn(ctx, c, copyName(moves.Name, 1), "is still Running, as its cell is only cut off", running); err != nil {
			return err
		}

		// Connected again, and still lost, the cell may stop Machines but not start them.
		if err := c.Connect(ctx); err != nil {
			return err
		}
		if err := w.authority(ctx, c, "the authority of "+c.Name()+" is revoked for the loss "+loss, func(a *runtimev1alpha1.CellAuthority) bool {
			return a.RevokedLoss == loss
		}); err != nil {
			return err
		}
		if err := w.power(ctx, stays, computev1alpha1.PowerOff); err != nil {
			return err
		}
		if err := w.reaches(ctx, stays, computev1alpha1.MachineStateStopped, 1); err != nil {
			return err
		}
		if err := w.power(ctx, stays, computev1alpha1.PowerOn); err != nil {
			return err
		}
		if err := w.copyIn(ctx, c, copyName(stays.Name, 1), "is not started before the cell is readmitted (Ready is AuthorityUnavailable)", refused); err != nil {
			return err
		}
		if err := waits(); err != nil {
			return fmt.Errorf("the lost cell %s is connected again:\n%w", c.Name(), err)
		}

		// It is cut off again when the operator confirms the loss.
		if err := c.Disconnect(ctx); err != nil {
			return err
		}
		if err := w.annotate(ctx, w.central, cc, computev1alpha1.AnnotationExclusionConfirmed, loss); err != nil {
			return err
		}
		if err := w.recovered(ctx, moves, "disk", runtimev1alpha1.FenceReasonCellLost); err != nil {
			return fmt.Errorf("after the operator confirmed that nothing of the cell %s runs:\n%w", c.Name(), err)
		}
		if err := w.fencedFirst(ctx, order, moves.Name); err != nil {
			return err
		}
		if now, _, err := w.cellOf(ctx, moves); err != nil {
			return err
		} else if now == c {
			return w.unexpected("the Machine moves is in another cell than "+c.Name(), errors.New(machineLine(moves)), 0)
		}

		// Connected again, it still has to be readmitted.
		if err := c.Connect(ctx); err != nil {
			return err
		}
		if err := w.await(ctx, "the cell "+c.Name()+" removes the copies of what it had when it was lost", func() error {
			for _, m := range []*computev1alpha1.Machine{moves, stays} {
				if err := isGone(ctx, c.api, w.key(copyName(m.Name, 1)), &runtimev1alpha1.MachineInstance{}); err != nil {
					return err
				}
			}
			return nil
		}, w.in(c, "get machineinstances -o yaml")); err != nil {
			return err
		}
		if err := isGone(ctx, c.api, w.key(copyName(stays.Name, 2)), &runtimev1alpha1.MachineInstance{}); err != nil {
			return w.unexpected("the cell "+c.Name()+" gets no Machine before it is readmitted", err, 0, w.in(c, "get machineinstances -o yaml"))
		}
		if err := w.readmit(ctx, c); err != nil {
			return err
		}
		if err := w.runs(ctx, stays, 2); err != nil {
			return fmt.Errorf("after the cell was readmitted:\n%w", err)
		}
		if err := w.fencedFirst(ctx, order, stays.Name); err != nil {
			return err
		}
		return w.runs(ctx, moves, 2)
	}, TwoCells)

var cleanup = scenario("cleanup",
	"After Machines were deleted in every state, and a namespace with a Machine in it, nothing of them is left in central, in the cells and on the hosts.",
	func(ctx context.Context, w *world) error {
		more, err := w.more(ctx, w.cells[0], true)
		if err != nil {
			return err
		}
		huge, err := w.class(ctx, "huge", more, "")
		if err != nil {
			return err
		}
		for _, v := range []string{"a", "b"} {
			if err := w.volume(ctx, v); err != nil {
				return err
			}
		}
		up, off := w.machine("running", w.cells, withVolume("a")), w.machine("off", w.cells, withVolume("b"))
		off.Spec.Power = computev1alpha1.PowerOff
		waiting := w.machine("waiting", w.cells, ofClass(huge))
		for _, m := range []*computev1alpha1.Machine{up, off, waiting} {
			if err := w.central.Create(ctx, m); err != nil {
				return err
			}
		}
		if err := w.runs(ctx, up, 1); err != nil {
			return err
		}
		if err := w.reaches(ctx, off, computev1alpha1.MachineStateStopped, 1); err != nil {
			return err
		}
		if err := w.unplaced(ctx, waiting); err != nil {
			return err
		}
		// The hosts have to report the machines first: otherwise a report
		// that there are none says nothing.
		for _, m := range []*computev1alpha1.Machine{up, off} {
			c, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			if err := w.inventory(ctx, c, h.Name(), "the host "+h.Name()+" reports the machine of "+m.Name, m.CreationTimestamp.Time,
				func(i *runtimev1alpha1.HostInventory) bool { return i.Machines > 0 }); err != nil {
				return err
			}
			// The runtime deletes one of them, and its answer is lost.
			if m == up {
				if err := h.LoseAnswers(ctx, "DeleteMachine", 1); errors.Is(err, sim.ErrExternal) {
					leaveOut(ctx, "a lost answer of the machine runtime: %v", err)
				} else if err != nil {
					return err
				}
			}
		}

		// One more is deleted as soon as a host has a reservation for it.
		early := w.machine("early", w.cells[:1])
		wait, err := w.on(ctx, w.cells[0].api, &runtimev1alpha1.HostAllocationList{}, "a host of "+w.cells[0].Name()+" has a reservation for the Machine early",
			func(o client.Object) bool { return w.entry(o, early.Name) != nil },
			func(client.Object) error { return w.central.Delete(ctx, early) })
		if err != nil {
			return err
		}
		if err := w.central.Create(ctx, early); err != nil {
			return err
		}
		if err := wait(); err != nil {
			return err
		}
		if err := w.deleteAll(ctx); err != nil {
			return err
		}

		// The whole namespace, with a Machine that runs in it.
		if err := w.create(ctx, w.machine("last", w.cells)); err != nil {
			return err
		}
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: w.ns}}
		if err := w.central.Delete(ctx, ns); err != nil {
			return err
		}
		if err := w.await(ctx, "the deleted namespace "+w.ns+" is gone from central", func() error {
			err := isGone(ctx, w.central, client.ObjectKey{Name: w.ns}, ns)
			if err == nil {
				return nil
			}
			for _, c := range ns.Status.Conditions {
				if c.Status == corev1.ConditionTrue {
					err = fmt.Errorf("%w; %s: %s", err, c.Reason, c.Message)
				}
			}
			return err
		}, w.inCentral("get namespace "+w.ns+" -o yaml")); err != nil {
			return err
		}
		return w.nothingLeft(ctx)
	})
