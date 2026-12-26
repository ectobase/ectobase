//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// cellPowerLoss is the restart of a whole cell without central: the first hosts that are
// back take no VM yet, or have no room for all of them.
var cellPowerLoss = withLoss("cell-power-loss",
	"Central is away, and every host of a full cell loses its power. They are back one after the other. The cell keeps each VM until a host has room for it and all of them run again, before central is back. Then central shows it, and gives no Machine a new epoch.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		// A host has 4 CPUs: each is full with one of each.
		var all []*computev1alpha1.Machine
		for _, size := range []struct {
			name string
			cpus int64
		}{{"three", 3}, {"one", 1}} {
			class, err := w.class(ctx, size.name, corev1.ResourceList{corev1.ResourceCPU: *quantity(size.cpus), corev1.ResourceMemory: *quantity(512 << 20)})
			if err != nil {
				return err
			}
			for i := range c.Hosts() {
				name := fmt.Sprintf("%s-%d", size.name, i)
				m := w.machine(name, []*cell{c}, withVolume(name), ofClass(class))
				if err := w.create(ctx, m); err != nil {
					return err
				}
				all = append(all, m)
			}
		}

		for _, h := range c.Hosts() {
			w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, h) })
		}
		w.atTheEnd(w.env.Central().Start)
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		for _, h := range c.Hosts() {
			if err := h.Kill(ctx); err != nil {
				return err
			}
		}
		if err := sleep(ctx, 40*time.Second); err != nil {
			return err
		}
		if err := w.await(ctx, "every host of "+c.Name()+" is lost", func() error {
			for _, h := range c.Hosts() {
				if err := w.lost(ctx, c, h); err != nil {
					return fmt.Errorf("%s: %w", h.Name(), err)
				}
			}
			return nil
		}, w.in(c, "get hosts -o yaml")); err != nil {
			return err
		}
		for i, h := range c.Hosts() {
			if i > 0 {
				if err := sleep(ctx, 3*time.Second); err != nil {
					return err
				}
			}
			if err := h.Reboot(ctx); err != nil {
				return err
			}
		}
		if err := w.await(ctx, "every VM of "+c.Name()+" runs again, though central is away", func() error {
			var off []error
			for _, m := range all {
				if x, err := w.execution(ctx, c, m); err != nil {
					off = append(off, fmt.Errorf("%s: %w", m.Name, err))
				} else if !running(x) || x.Spec.Epoch == w.nth(m, 1) {
					off = append(off, errors.New(line(x)))
				}
			}
			return errors.Join(off...)
		}, w.in(c, "get machineinstances,hostallocations -o yaml")); err != nil {
			return err
		}
		if err := w.env.Central().Start(ctx); err != nil {
			return err
		}
		return w.await(ctx, "central shows that every VM runs, at the epoch that it gave it", func() error {
			for _, m := range all {
				if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
					return err
				}
				if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Epoch != 1 || m.Status.ExecutionEpoch == w.nth(m, 1) {
					return errors.New(machineLine(m))
				}
			}
			return nil
		}, w.inCentral("get machines,machineinstances -o yaml"))
	}, TwoHosts)

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(d):
		return nil
	}
}

var centralAway = scenario("central-away",
	"Central is away for longer than a cell may be silent, and no host is lost. The VM runs on, and a computelet that restarts meanwhile adopts it. Central is back before the cell reaches it, and does not take its own absence for the cell's. Then every object is the one from before, no cell or host is lost, and nothing was fenced or blocked. Then the Machine gets a volume with an off and on, and gives it back.",
	func(ctx context.Context, w *world) error {
		const more = "more"
		for _, name := range []string{"disk", more} {
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			if err := w.volumeIs(ctx, name, "1Gi"); err != nil {
				return err
			}
		}
		m := w.machine("steady", w.cells[:1], withVolume("disk"))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		c, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		before, err := w.uids(ctx, c)
		if err != nil {
			return err
		}
		runsOn, err := w.watchRunning(ctx, c, w.run(m, 1))
		if err != nil {
			return err
		}

		lease := &coordinationv1.Lease{}
		key := client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(c.Name())}
		if err := w.central.Get(ctx, key, lease); err != nil {
			return err
		}
		if lease.Spec.LeaseDurationSeconds == nil {
			return errors.New("the Lease " + key.String() + " has no duration")
		}
		lasts := time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second

		w.atTheEnd(c.Connect)
		w.atTheEnd(w.env.Central().Start)
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		stopped := time.Now()
		// Its host had no loss: a computelet starts within its Lease.
		restarted := time.Now()
		if err := errors.Join(h.Kill(ctx), h.Start(ctx)); err != nil {
			return err
		}
		if err := w.inventory(ctx, c, h.Name(), "the restarted computelet of "+h.Name()+" knows its VM", restarted, func(i *runtimev1alpha1.HostInventory) bool {
			return i.Machines == 1 && len(i.ForeignMachines) == 0 && len(i.UnresolvedOperations) == 0
		}); err != nil {
			return err
		}

		// Two Leases are, with fast timings, longer than a cell may be silent. By the
		// renewal that central has stored, the cell is lost now, so central must count from
		// its own start. A cell that renews before central looks would hide it if it does not.
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(time.Until(stopped.Add(2 * lasts))):
		}
		if err := errors.Join(c.Disconnect(ctx), w.env.Central().Start(ctx)); err != nil {
			return err
		}
		if err := w.await(ctx, "central, back before "+c.Name()+" reaches it, waits for a renewal of the cell's Lease", func() error {
			got := &computev1alpha1.ComputeCell{}
			if err := w.central.Get(ctx, client.ObjectKey{Name: c.Name()}, got); err != nil {
				return err
			}
			if r := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionConnected); r == nil || r.Reason != computev1alpha1.ReasonObserving {
				return errors.New(conditions(got.Status.Conditions))
			}
			return nil
		}, w.inCentral("get computecell "+c.Name()+" -o yaml")); err != nil {
			return err
		}
		if err := c.Connect(ctx); err != nil {
			return err
		}
		if err := w.whole(ctx); err != nil {
			return fmt.Errorf("central is back:\n%w", err)
		}
		if err := w.runsAt(ctx, m, 1); err != nil {
			return err
		}
		after, err := w.uids(ctx, c)
		if err != nil {
			return err
		}
		if !maps.Equal(before, after) {
			return w.unexpected(fmt.Sprintf("the objects are those from before: %v", before), fmt.Errorf("there are %v", after), 0, w.inCentral("get machineinstances,volumeattachments,networkattachments -o yaml"))
		}
		// The computelet repeats what is to run, so the VM is there more than once.
		if runs, err := h.Runs(ctx); err != nil {
			return err
		} else if err := nothingElse(runs, sim.Run{Machine: m.UID, Epoch: w.nth(m, 1)}); err != nil {
			return w.unexpected("since the Machine "+m.Name+" runs, the runtime of "+h.Name()+" was asked to run nothing else", err, 0)
		}
		if err := runsOn(); err != nil {
			return err
		}

		// Everything goes on as before.
		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) {
			s.Volumes = append(s.Volumes, computev1alpha1.MachineVolume{Name: more, VolumeRef: computev1alpha1.LocalObjectReference{Name: more}})
		}); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, interfaceName}, []string{more}); err != nil {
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
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, more, interfaceName}, nil); err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, h, more, true, &runtimev1alpha1.VolumeAttachment{}, func(s *computev1alpha1.MachineSpec) { s.Volumes = s.Volumes[:1] }); err != nil {
			return err
		}
		return w.runsAt(ctx, m, 1)
	})

// nothingElse: only is among runs, and nothing else after it. What was there before it is
// of the scenarios before this one, as the runs count from the host's boot.
func nothingElse(runs []sim.Run, only sim.Run) error {
	first := slices.Index(runs, only)
	if first < 0 || slices.ContainsFunc(runs[first:], func(r sim.Run) bool { return r != only }) {
		return fmt.Errorf("it was asked for %+v, and the Machine is %+v", runs, only)
	}
	return nil
}

// uids are the UIDs of the scenario's instances and grants, in central and in c.
func (w *world) uids(ctx context.Context, c *cell) (map[string]string, error) {
	found := map[string]string{}
	for where, api := range map[string]client.Client{"central": w.central, c.Name(): c.api} {
		for _, l := range []client.ObjectList{&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}} {
			all, err := w.objects(ctx, api, l)
			if err != nil {
				return nil, err
			}
			for _, o := range all {
				found[fmt.Sprintf("%s: %T %s", where, o, o.GetName())] = string(o.GetUID())
			}
		}
	}
	return found, nil
}
