//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var unsureSource = withLoss("unsure-source",
	"A cell moves its VMs, live and offline, away from a host that lets go of the disks without knowing whether every write arrived. The cell cuts each old epoch off by itself, also without central, and the VM starts from its disks where it moved to. Between cells it is the same. The host of the last move even reboots before it says anything. The Machine says each time what may be missing.",
	func(ctx context.Context, w *world) error { return w.unsure(ctx, true) }, TwoCells, TwoHosts, Delegation)

var unsureSourceByCentral = withLoss("unsure-source-by-central",
	"The same for VMs that central moves, and central cuts the old epochs off.",
	func(ctx context.Context, w *world) error { return w.unsure(ctx, false) }, TwoCells, TwoHosts, LiveNetwork)

func (w *world) unsure(ctx context.Context, byCell bool) error {
	here, there := w.cells[0], w.cells[1]
	var class string
	var err error
	if byCell {
		class, err = w.delegated(ctx, "unsure", smallVM)
	} else {
		class, err = w.class(ctx, "unsure", smallVM)
	}
	if err != nil {
		return err
	}
	for _, c := range w.cells {
		for _, h := range c.Hosts() {
			w.atTheEnd(func(ctx context.Context) error {
				return errors.Join(h.LosesWrites(ctx, false), h.KeepsDisks(ctx, false), w.setDrain(ctx, c, h, false))
			})
		}
	}
	// One moves live, with two disks. The other has one, whose class forbids that.
	for _, name := range []string{"live", "live-more"} {
		if err := w.volume(ctx, name); err != nil {
			return err
		}
	}
	live := w.machine("live", w.cells[:1], withVolume("live"), ofClass(class))
	live.Spec.Volumes = append(live.Spec.Volumes, computev1alpha1.MachineVolume{Name: "more", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "live-more"}})
	if err := w.offlineOnly(ctx); err != nil {
		return err
	}
	if err := w.volume(ctx, "offline"); err != nil {
		return err
	}
	offline := w.machine("offline", w.cells[:1], withVolume("offline"), ofClass(class))
	writers := w.watchWriters(ctx)

	for _, m := range []*computev1alpha1.Machine{live, offline} {
		if err := w.create(ctx, m); err != nil {
			return err
		}
		if err := w.movesUnsure(ctx, m, here, func(h *sim.Host) error {
			if byCell {
				w.atTheEnd(w.env.Central().Start)
				if err := w.env.Central().Stop(ctx); err != nil {
					return err
				}
			}
			return w.setDrain(ctx, here, h, true)
		}, (*sim.Host).LosesWrites, func(h *sim.Host) error {
			if byCell {
				if err := w.env.Central().Start(ctx); err != nil {
					return err
				}
			}
			return w.undrain(ctx, here, h)
		}); err != nil {
			return fmt.Errorf("the VM of %s moves inside %s:\n%w", m.Name, here.Name(), err)
		}
		mode := computev1alpha1.MigrationModeLive
		if m == offline {
			mode = computev1alpha1.MigrationModeOffline
		}
		moves := func(to *cell) func(*sim.Host) error {
			return func(*sim.Host) error {
				if err := w.allow(ctx, m, to); err != nil {
					return err
				}
				return w.migrate(ctx, m, mode)
			}
		}
		if err := w.movesUnsure(ctx, m, there, moves(there), (*sim.Host).LosesWrites, nil); err != nil {
			return fmt.Errorf("the VM of %s moves to %s:\n%w", m.Name, there.Name(), err)
		}
		if m != live {
			continue
		}
		// The disks are only gone with the host's generation, which nobody can vouch for.
		if err := w.movesUnsure(ctx, m, here, moves(here), (*sim.Host).KeepsDisks, func(h *sim.Host) error { return nil }); err != nil {
			return fmt.Errorf("the VM of %s moves to %s, and its old host reboots:\n%w", m.Name, here.Name(), err)
		}
	}
	return writers()
}

// movesUnsure has m leave its host by order, after fault has begun there, and waits until
// its VM runs on another host of the cell to and the Machine says what it may have lost.
// A host that keeps its disks reboots once it was told to let go of them.
func (w *world) movesUnsure(ctx context.Context, m *computev1alpha1.Machine, to *cell, order func(*sim.Host) error, fault func(*sim.Host, context.Context, bool) error, after func(*sim.Host) error) error {
	if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
		return err
	}
	from, host, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	_, old, err := w.placesOf(ctx, from, m)
	if err != nil || old == nil {
		return errors.Join(err, fmt.Errorf("%s runs in %s: %t", m.Name, from.Name(), old != nil))
	}
	look := w.lookBetween(from, to)
	if err := fault(host, ctx, true); err != nil {
		return err
	}
	begun := time.Now()
	if err := order(host); err != nil {
		return err
	}
	if after != nil && to != from {
		if err := w.await(ctx, host.Name()+" is told to let go of a disk of "+old.Name, func() error {
			list := &runtimev1alpha1.VolumeAttachmentList{}
			if err := from.api.List(ctx, list, client.InNamespace(w.ns)); err != nil {
				return err
			}
			for _, g := range list.Items {
				if strings.HasPrefix(g.Name, old.Name+".") && !g.DeletionTimestamp.IsZero() {
					return nil
				}
			}
			return errors.New("none of its grants is being deleted")
		}, look...); err != nil {
			return err
		}
		if err := errors.Join(fault(host, ctx, false), host.Reboot(ctx)); err != nil {
			return err
		}
	}
	var x *runtimev1alpha1.MachineInstance
	if err := w.await(ctx, "the VM of "+m.Name+" runs in "+to.Name()+", away from host "+host.Name(), func() error {
		var err error
		if _, x, err = w.placesOf(ctx, to, m); err != nil {
			return err
		}
		if x == nil {
			return errors.New("it has no host there")
		}
		if x.UID == old.UID || !running(x) || !x.DeletionTimestamp.IsZero() || x.Spec.Role == runtimev1alpha1.RoleMigrationTarget ||
			meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested) || x.Spec.Migration != nil {
			return errors.New(line(x))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	took := time.Since(begun)
	if to == from && x.Spec.HostRef.Name == host.Name() {
		return w.unexpected("the VM of "+m.Name+" left host "+host.Name(), errors.New(line(x)), 0, look...)
	}
	if t := x.Spec.TargetHostRef; m.Name == "live" && (t == nil || t.Name != x.Spec.HostRef.Name) {
		return w.unexpected("the VM of "+m.Name+" starts again on the host that it moved to", errors.New(line(x)), 0, look...)
	}
	if err := fault(host, ctx, false); err != nil {
		return err
	}
	if after != nil {
		if err := after(host); err != nil {
			return err
		}
	}
	if err := w.await(ctx, "the Machine "+m.Name+" runs, and says that the last writes on host "+host.Name()+" may be missing", func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		said := []string{machineLine(m)}
		found := false
		for _, kind := range []string{computev1alpha1.ConditionMigration, computev1alpha1.ConditionRecovery} {
			c := meta.FindStatusCondition(m.Status.Conditions, kind)
			if c == nil {
				continue
			}
			said = append(said, fmt.Sprintf("%s=%s/%s: %s", kind, c.Status, c.Reason, c.Message))
			found = found || strings.Contains(c.Message, "host "+host.Name()+" ") && strings.Contains(c.Message, "may be missing")
			if m.Name == "live" && kind == computev1alpha1.ConditionMigration && c.Reason == computev1alpha1.ReasonSucceeded {
				return errors.New("a live migration without the guest's memory is no success:\n" + c.Message)
			}
		}
		if !found || m.Status.Host != x.Spec.HostRef.Name || m.Status.State != computev1alpha1.MachineStateRunning || computev1alpha1.MigrationActive(m.Status.Migration) {
			return errors.New(strings.Join(said, "\n"))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	note(ctx, "%s, %s -> %s: the VM runs again after %.0f s", m.Name, host.Name(), x.Spec.HostRef.Name, took.Seconds())
	return w.nothingOf(ctx, old.Name, from)
}

// watchWriters looks all the while that no storage lets two attachments write to one
// volume. The returned func ends that and says what it saw.
func (w *world) watchWriters(ctx context.Context) func() error {
	ctx, stop := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { stop(); return nil })
	seen := make(chan error, 1)
	go func() {
		var wrong error
		for ctx.Err() == nil && wrong == nil {
			wrong = w.oneWriter(ctx)
			time.Sleep(10 * time.Millisecond)
		}
		seen <- wrong
	}()
	return func() error {
		stop()
		if err := <-seen; err != nil {
			return w.unexpected("at most one attachment may write to a volume", err, 0)
		}
		return nil
	}
}
