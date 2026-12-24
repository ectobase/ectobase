//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var targetLost = withLoss("target-lost",
	"The host that a VM is to move to is lost after the VM was stopped for the move. Its Machine starts on another host. Nothing is fenced, as the lost host never got the disk or the network.",
	func(ctx context.Context, w *world) error {
		if err := w.offlineOnly(ctx); err != nil {
			return err
		}
		c := w.cells[0]
		stops, err := w.watchStops(ctx, w.central)
		if err != nil {
			return err
		}
		if err := w.volume(ctx, "vm"); err != nil {
			return err
		}
		m := w.machine("vm", w.cells[:1], withVolume("vm"))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		_, from, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		// The old host cannot let go before the other one is lost.
		if err := from.LoseAnswers(ctx, "DeleteMachine", 1000); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: the loss of the target host, as the machine runtime is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return from.LoseAnswers(ctx, "DeleteMachine", 0) })
		if err := w.migrate(ctx, m, computev1alpha1.MigrationModeOffline); err != nil {
			return err
		}
		if err := w.await(ctx, "the epoch 1 of the Machine is released for the move (status.release)", func() error {
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			if m.Status.Release == nil {
				return errors.New(machineLine(m) + "; " + condition(m.Status.Conditions, computev1alpha1.ConditionMigration))
			}
			return nil
		}, w.inCentral("get machine vm -o yaml")); err != nil {
			return err
		}
		name, err := stops.reservedFirst(w, copyName(m.Name, 1))
		if err != nil {
			return err
		}
		var to *sim.Host
		for _, h := range c.Hosts() {
			if h.Name() == name && name != from.Name() {
				to = h
			}
		}
		if to == nil {
			return w.unexpected("the next one has another host of "+c.Name()+" than "+from.Name(), fmt.Errorf("it has %q", name), 0)
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, to) })
		if err := to.Kill(ctx); err != nil {
			return err
		}
		if err := w.await(ctx, "the host "+to.Name()+" is Lost", func() error {
			h := &runtimev1alpha1.Host{}
			if err := c.api.Get(ctx, client.ObjectKey{Name: to.Name()}, h); err != nil {
				return err
			}
			if !meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost) {
				return errors.New(condition(h.Status.Conditions, runtimev1alpha1.ConditionLost))
			}
			return nil
		}, w.in(c, "get host "+to.Name()+" -o yaml")); err != nil {
			return err
		}
		if err := from.LoseAnswers(ctx, "DeleteMachine", 0); err != nil {
			return err
		}

		if err := w.await(ctx, "the Machine runs on another host than the lost "+to.Name(), func() error {
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			if s := m.Status; s.State != computev1alpha1.MachineStateRunning || s.Epoch < 2 || s.Host == "" || s.Host == to.Name() {
				return errors.New(machineLine(m))
			}
			return nil
		}, w.inCentral("get machine vm -o yaml"), w.inCentral("get machineinstances -o yaml")); err != nil {
			return err
		}
		fences := &runtimev1alpha1.FenceList{}
		if err := w.central.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
			return err
		}
		if len(fences.Items) > 0 {
			return w.unexpected("nothing is fenced", errors.New(line(&fences.Items[0])), 0, w.inCentral("get fences -o yaml"))
		}
		return nil
	}, TwoHosts)
