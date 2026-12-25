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

	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var centralAway = scenario("central-away",
	"Central is away for longer than a cell's authority lasts, and no host is lost. The VM runs on, and a computelet that restarts meanwhile adopts it. Once central is back, every object is the one from before, no cell or host is lost, and nothing was fenced or blocked. Then the Machine gets a volume with an off and on, and gives it back.",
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
		runsOn, err := w.watchRunning(ctx, c, copyName(m.Name, 1))
		if err != nil {
			return err
		}

		w.atTheEnd(w.env.Central().Start)
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		if err := w.authority(ctx, c, "without central, the authority of "+c.Name()+" to start Machines runs out", func(a *runtimev1alpha1.CellAuthority) bool {
			return a.ValidUntil != nil && !a.ValidUntil.After(time.Now())
		}); err != nil {
			return err
		}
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

		if err := w.env.Central().Start(ctx); err != nil {
			return err
		}
		if err := w.whole(ctx); err != nil {
			return fmt.Errorf("central is back:\n%w", err)
		}
		if err := w.authority(ctx, c, "the cell "+c.Name()+" may start Machines again", func(a *runtimev1alpha1.CellAuthority) bool {
			return a.ValidUntil != nil && a.ValidUntil.After(time.Now())
		}); err != nil {
			return err
		}
		if err := w.runs(ctx, m, 1); err != nil {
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
		} else if i := slices.IndexFunc(runs, func(r sim.Run) bool { return r != sim.Run{Machine: m.UID, Epoch: 1} }); i >= 0 {
			return w.unexpected("the runtime of "+h.Name()+" was asked to run nothing but the Machine "+m.Name+" at epoch 1", fmt.Errorf("it was asked to run %+v", runs[i]), 0)
		}
		if err := runsOn(); err != nil {
			return err
		}

		// Everything goes on as before.
		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) {
			s.Volumes = append(s.Volumes, computev1alpha1.MachineVolume{Name: more, VolumeRef: &computev1alpha1.LocalObjectReference{Name: more}})
		}); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, interfaceName}, []string{more}); err != nil {
			return err
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOff); err != nil {
			return err
		}
		if err := w.reaches(ctx, m, computev1alpha1.MachineStateStopped, 1); err != nil {
			return err
		}
		if err := w.power(ctx, m, computev1alpha1.PowerOn); err != nil {
			return err
		}
		if err := w.runs(ctx, m, 1); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, more, interfaceName}, nil); err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, h, more, true, &runtimev1alpha1.VolumeAttachment{}, func(s *computev1alpha1.MachineSpec) { s.Volumes = s.Volumes[:1] }); err != nil {
			return err
		}
		return w.runs(ctx, m, 1)
	})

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
