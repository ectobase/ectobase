//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var mixedGroups = withLoss("mixed-groups",
	"A drain moves a VM offline to a host of another group. Once all hosts have had the update, it moves live. On the next update its host is lost. The cell fences the VM and starts it again in the other group.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		// In an attached environment even the initial groups can differ.
		before := groups{}
		for _, h := range c.Hosts() {
			group, err := h.MigrationGroup(ctx)
			if err != nil {
				return err
			}
			before[h] = group
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setGroups(ctx, c, before) })
		if err := w.setGroups(ctx, c, otherGroups(c, nil, w.ns+"-initial")); err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, c.api)
		if err != nil {
			return err
		}
		m := w.machine("vm", w.cells[:1])
		if err := w.create(ctx, m); err != nil {
			return err
		}
		if err := w.liveNetwork(ctx); err != nil {
			return err
		}
		_, first, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}

		// Only the host of the VM keeps its old group.
		updated := w.ns + "-updated"
		if err := w.setGroups(ctx, c, otherGroups(c, first, updated)); err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, first, false) })
		if err := w.setDrain(ctx, c, first, true); err != nil {
			return err
		}
		old := w.run(m, 1)
		now, err := w.runsAfresh(ctx, m, first, c, old)
		if err != nil {
			return err
		}
		if !freshRun(now, w.run(m, 2)) {
			return w.unexpected("a VM never moves live to another group", errors.New(line(now)), 0, w.in(c, "get hosts,machineinstances -o yaml"))
		}
		if err := w.wentThere(ctx, m, c, stops, old); err != nil {
			return err
		}
		if err := w.leftEmpty(ctx, c, first); err != nil {
			return err
		}

		// The last host gets the update. A drain can now take the VM's memory along.
		if err := w.setGroups(ctx, c, groups{first: updated}); err != nil {
			return err
		}
		if err := w.undrain(ctx, c, first); err != nil {
			return err
		}
		second := w.hostNamed(c, now.Spec.HostRef.Name)
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, second, false) })
		if err := w.setDrain(ctx, c, second, true); err != nil {
			return err
		}
		_, moved, err := w.wentLive(ctx, c, m, second, stops)
		if err != nil {
			return err
		}
		if err := w.leftEmpty(ctx, c, second); err != nil {
			return err
		}
		if err := w.undrain(ctx, c, second); err != nil {
			return err
		}

		// During the next update the only host of the old group is lost.
		lost := w.hostNamed(c, moved.Spec.HostRef.Name)
		if err := w.setGroups(ctx, c, otherGroups(c, lost, w.ns+"-next")); err != nil {
			return err
		}
		order, err := w.record(ctx)
		if err != nil {
			return err
		}
		loss := lossOfRun{in: c, fence: fenceName(m, moved.Spec.Epoch), next: copyName(m.Name, moved.Spec.Epoch+1), reason: runtimev1alpha1.FenceReasonHostLost}
		w.returnAtTheEnd(c, lost)
		if err := lost.Kill(ctx); err != nil {
			return err
		}
		again, err := w.runsAfresh(ctx, m, lost, c, moved.Name)
		if err != nil {
			return err
		}
		if !freshRun(again, loss.next) {
			return w.unexpected("the VM starts anew at the next epoch on a host of the new group", errors.New(line(again)), 0)
		}
		if err := w.fencedFirst(ctx, order, loss); err != nil {
			return err
		}
		return w.fenced(ctx, m, m.Name, loss)
	}, TwoHosts, LiveNetwork)

// onlyLive loses no host, so a fence in it is a fault.
var onlyLive = scenario("only-live",
	"A VM that may only move live is on a drained host, and no other host is in its group. It runs on, and the Host names it and says why it stays. Then another host comes into the group, and the VM moves there live.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		before := groups{}
		for _, h := range c.Hosts() {
			group, err := h.MigrationGroup(ctx)
			if err != nil {
				return err
			}
			before[h] = group
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setGroups(ctx, c, before) })
		own := w.ns + "-own"
		if err := w.setGroups(ctx, c, otherGroups(c, nil, own)); err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, c.api)
		if err != nil {
			return err
		}
		class, err := w.class(ctx, "only-live", smallVM, computev1alpha1.MigrationModeLive)
		if err != nil {
			return err
		}
		m := w.machine("vm", w.cells[:1], ofClass(class))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		if err := w.liveNetwork(ctx); err != nil {
			return err
		}
		_, from, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		if err := w.setGroups(ctx, c, otherGroups(c, from, w.ns+"-other")); err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		if err := w.drainSays(ctx, c, from, "names the Machine that cannot move, and says why", func(d *metav1.Condition) bool {
			return d != nil && d.Status == metav1.ConditionFalse && strings.Contains(d.Message, m.Namespace+"/"+m.Name+" ("+runtimev1alpha1.ReasonNoPlaceInCell)
		}); err != nil {
			return err
		}
		if err := w.runs(ctx, m, 1); err != nil {
			return fmt.Errorf("while no other host is in its group:\n%w", err)
		}
		if err := w.setGroups(ctx, c, otherGroups(c, from, own)); err != nil {
			return err
		}
		if _, _, err := w.wentLive(ctx, c, m, from, stops); err != nil {
			return fmt.Errorf("another host came into the group:\n%w", err)
		}
		if err := w.drained(ctx, c, from); err != nil {
			return err
		}
		return w.leftEmpty(ctx, c, from)
	}, TwoHosts, LiveNetwork)

// freshRun checks that the next execution did not receive another VM's memory.
// A live attempt that was begun and then rolled back would have used an epoch.
func freshRun(x *runtimev1alpha1.MachineInstance, next string) bool {
	return x.Name == next && (x.Spec.Migration == nil || x.Spec.Migration.ReceiveAttemptID == "")
}

type groups map[*sim.Host]string

func otherGroups(c *cell, busy *sim.Host, group string) groups {
	updates := groups{}
	for _, h := range c.Hosts() {
		if busy == nil || h.Name() != busy.Name() {
			updates[h] = group
		}
	}
	return updates
}

// setGroups asks all runtimes first, then waits for their heartbeats together.
// Restore as much as possible even when one host fails. A label may be a digest
// of the group, or absent when the host can take no live move.
func (w *world) setGroups(ctx context.Context, c *cell, changes groups) error {
	labels := map[string]string{}
	var errs []error
	for h, group := range changes {
		label, err := h.SetMigrationGroup(ctx, group)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		labels[h.Name()] = label
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	return w.await(ctx, "the hosts of "+c.Name()+" report their new migration groups", func() error {
		hosts := &runtimev1alpha1.HostList{}
		if err := c.api.List(ctx, hosts); err != nil {
			return err
		}
		seen := 0
		for i := range hosts.Items {
			h := &hosts.Items[i]
			want, check := labels[h.Name]
			if !check {
				continue
			}
			got, present := h.Labels[runtimev1alpha1.LabelMigrationGroup]
			if got != want || present != (want != "") {
				return fmt.Errorf("%s reports %q (present %t), want %q", h.Name, got, present, want)
			}
			seen++
		}
		if seen != len(labels) {
			return fmt.Errorf("found %d of %d hosts", seen, len(labels))
		}
		return nil
	}, w.in(c, "get hosts -o yaml"))
}
