//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var cellLive = withLoss("cell-live",
	"Without central, a host is drained, and its cell moves the VMs live to another host: none is stopped, and each goes on with its memory although its old host takes a while to let go of the disk. Then a host is lost before a VM could come to it, and the VM runs on where it was. At last a host is lost just after its VM left it, and before it could say so: the epoch is cut off, and the VM starts anew.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		class, err := w.class(ctx, "live", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("256Mi")})
		if err != nil {
			return err
		}
		stops, err := w.watchStops(ctx, c.api)
		if err != nil {
			return err
		}
		// All on one host, as only that one takes them.
		from, machines := c.Hosts()[0], []*computev1alpha1.Machine{}
		others := func(h *sim.Host, drain bool) error {
			for _, o := range c.Hosts() {
				if o.Name() == h.Name() {
					continue
				}
				if err := w.setDrain(ctx, c, o, drain); err != nil {
					return err
				}
			}
			return nil
		}
		for _, h := range c.Hosts() {
			w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, h, false) })
		}
		if err := others(from, true); err != nil {
			return err
		}
		for _, name := range []string{"first", "second"} {
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			m := w.machine(name, w.cells[:1], withVolume(name), ofClass(class))
			if err := w.create(ctx, m); err != nil {
				return err
			}
			machines = append(machines, m)
		}
		if err := others(from, false); err != nil {
			return err
		}

		// Central has no part in it.
		w.atTheEnd(w.env.Central().Start)
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		// The cell knows that a VM has left before its old host says what became of the
		// disk. Without that word the guest would lose its memory, so the target waits.
		w.atTheEnd(func(ctx context.Context) error { return from.LateStatements(ctx, 0) })
		if err := from.LateStatements(ctx, 2*time.Second); err != nil {
			return err
		}
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		var old []string
		for _, m := range machines {
			before, _, err := w.wentLive(ctx, c, m, from, stops)
			if err != nil {
				return fmt.Errorf("without central, the host %s is drained:\n%w", from.Name(), err)
			}
			old = append(old, before)
		}
		if err := w.drained(ctx, c, from); err != nil {
			return fmt.Errorf("without central:\n%w", err)
		}
		if err := from.LateStatements(ctx, 0); err != nil {
			return err
		}
		if err := w.env.Central().Start(ctx); err != nil {
			return err
		}
		for _, name := range old {
			if err := w.nothingOf(ctx, name, c); err != nil {
				return err
			}
		}
		if err := w.leftEmpty(ctx, c, from); err != nil {
			return err
		}
		for _, m := range machines {
			if err := w.runs(ctx, m, 1); err != nil {
				return fmt.Errorf("central is back:\n%w", err)
			}
		}
		if err := w.remove(ctx, machines[1]); err != nil {
			return err
		}

		// The only other host never says where it receives the VM, and is lost.
		m := machines[0]
		now, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		here := w.hostNamed(c, now.Spec.HostRef.Name)
		if err := others(from, true); err != nil {
			return err
		}
		if err := w.undrain(ctx, c, from); err != nil {
			return err
		}
		if err := from.LoseAnswers(ctx, "PrepareMigration", 1000); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: the loss of a host during a live migration, as the machine runtime is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, from) })
		target := copyName(m.Name, now.Spec.Epoch+1)
		look := []string{w.in(c, "get machineinstances,volumeattachments -o yaml")}
		if err := w.toReceive(ctx, c, target); err != nil {
			return err
		}
		if err := from.Kill(ctx); err != nil {
			return err
		}
		if err := w.await(ctx, "the host "+from.Name()+" is Lost", func() error { return w.lost(ctx, c, from) }, w.in(c, "get host "+from.Name()+" -o yaml")); err != nil {
			return err
		}
		// It could never write, so its backends need no word of that host. The copies stay
		// until it is back, and has nothing of them left.
		if err := w.await(ctx, "the backends let go of what "+target+" was to have on "+from.Name()+", which is lost", func() error {
			for _, g := range []client.Object{&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: target + "." + volumeName}},
				&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: target + "." + interfaceName}}} {
				if err := c.api.Get(ctx, w.key(g.GetName()), g); apierrors.IsNotFound(err) {
					continue
				} else if err != nil {
					return err
				}
				if g.GetDeletionTimestamp().IsZero() || controllerutil.ContainsFinalizer(g, storagev1alpha1.FinalizerVolumeProvider) || controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerNetworkProvider) {
					return errors.New(line(g))
				}
			}
			return nil
		}, look...); err != nil {
			return err
		}
		if err := stops.power(now.Name); err != nil {
			return w.unexpected("the VM of "+m.Name+" runs on", err, 0, look...)
		}
		if x, err := w.execution(ctx, c, m); err != nil {
			return err
		} else if x.UID != now.UID || !running(x) {
			return w.unexpected("the VM of "+m.Name+" is still on "+here.Name(), errors.New(line(x)), 0, look...)
		}
		if err := from.LoseAnswers(ctx, "PrepareMigration", 0); err != nil {
			return err
		}
		if err := w.returnHost(ctx, c, from); err != nil {
			return err
		}
		if err := w.nothingOf(ctx, target, c); err != nil {
			return fmt.Errorf("the VM was to move to the host %s, which was lost and is back:\n%w", from.Name(), err)
		}

		// It goes there now. Its host crashes at its next call, which sends the VM.
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, here) })
		if err := here.CrashAt(ctx, sim.CrashAfterCall); err != nil {
			return err
		}
		if err := w.await(ctx, "the VM of "+m.Name+", whose host "+here.Name()+" was lost, runs at a new epoch", func() error {
			x, err := w.execution(ctx, c, m)
			if err != nil {
				return err
			}
			if !running(x) || x.Spec.HostRef.Name != from.Name() || x.Spec.Epoch < now.Spec.Epoch+3 {
				return errors.New(line(x))
			}
			return w.lost(ctx, c, here)
		}, look...); err != nil {
			return err
		}
		if err := w.returnHost(ctx, c, here); err != nil {
			return err
		}
		if err := others(from, false); err != nil {
			return err
		}
		return w.nothingOf(ctx, now.Name, c)
	}, TwoHosts)

// toReceive waits until the cell c gave the execution target its host and its grants, so
// that it can receive a VM.
func (w *world) toReceive(ctx context.Context, c *cell, target string) error {
	return w.await(ctx, "the execution "+target+" in "+c.Name()+" is to receive the VM", func() error {
		t, v := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}
		if err := c.api.Get(ctx, w.key(target), t); err != nil {
			return err
		}
		if t.Spec.Role != runtimev1alpha1.RoleMigrationTarget || t.Spec.HostRef == nil || t.Spec.Reservation != nil {
			return errors.New(line(t))
		}
		if err := c.api.Get(ctx, w.key(target+"."+volumeName), v); err != nil {
			return err
		}
		if v.Status.Authorization == nil {
			return errors.New(line(v))
		}
		return nil
	}, w.in(c, "get machineinstances,volumeattachments -o yaml"))
}

// wentLive waits until the cell c moved the Machine m live away from the host
// from. It returns the name of what ran there, which was never told to stop.
func (w *world) wentLive(ctx context.Context, c *cell, m *computev1alpha1.Machine, from *sim.Host, stops *stops) (string, *runtimev1alpha1.MachineInstance, error) {
	var x *runtimev1alpha1.MachineInstance
	look := []string{w.in(c, "get machineinstances -o yaml"), w.in(c, "get volumeattachments,networkattachments -o yaml")}
	if err := w.await(ctx, "the Machine "+m.Name+" runs on another host of "+c.Name()+" than "+from.Name(), func() (err error) {
		if x, err = w.execution(ctx, c, m); err != nil {
			return err
		}
		if !running(x) || x.Spec.HostRef == nil || x.Spec.HostRef.Name == from.Name() {
			return errors.New(line(x))
		}
		return nil
	}, look...); err != nil {
		return "", nil, err
	}
	old := copyName(m.Name, x.Spec.Epoch-1)
	if x.Spec.Migration == nil || x.Spec.Migration.ReceiveAttemptID == "" {
		return "", nil, w.unexpected("the VM of "+m.Name+" came by a live migration", errors.New(line(x)), 0, look...)
	}
	if err := stops.power(old); err != nil {
		return "", nil, w.unexpected("the VM of "+m.Name+" is not stopped for the move", err, 0, look...)
	}
	return old, x, nil
}

func (w *world) hostNamed(c *cell, name string) *sim.Host {
	for _, h := range c.Hosts() {
		if h.Name() == name {
			return h
		}
	}
	return nil
}
