//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var knownCells = withLoss("known-cells",
	"Central is away, and the network and the storage provider restart. Then a host is lost. The providers still know the cell from before, so it recovers the VM by itself on another host. Once central is back, it follows.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		m, class, err := w.byItself(ctx, "vm", c)
		if err != nil {
			return err
		}
		vol := &storagev1alpha1.Volume{}
		if err := w.central.Get(ctx, w.key(m.Name), vol); err != nil {
			return err
		}
		providers := []*sim.Provider{w.env.Provider(class.Spec.Plugin), w.env.Provider(vol.Status.VolumePoolRef.Name)}
		w.atTheEnd(func(ctx context.Context) error {
			errs := []error{w.env.Central().Start(ctx)}
			for _, p := range providers {
				if err := p.Start(ctx); !errors.Is(err, sim.ErrExternal) {
					errs = append(errs, err)
				}
			}
			return errors.Join(errs...)
		})
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		for _, p := range providers {
			if err := p.Stop(ctx); err != nil {
				return err
			}
		}
		for _, p := range providers {
			if err := p.Start(ctx); err != nil {
				return err
			}
		}
		h, err := w.recoversByItself(ctx, m, c)
		if err != nil {
			return fmt.Errorf("central is away, and the providers restarted:\n%w", err)
		}
		if err := errors.Join(w.env.Central().Start(ctx), w.returnHost(ctx, c, h)); err != nil {
			return err
		}
		return w.await(ctx, "central shows the Machine "+m.Name+" running on its new host", func() error {
			x, err := w.execution(ctx, c, m)
			if err != nil {
				return err
			}
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			if x.Spec.HostRef == nil || m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Host != x.Spec.HostRef.Name {
				return errors.New(machineLine(m))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml"))
	}, TwoHosts, Delegation, SimulatedProvider)

// byItself starts a Machine with a volume of its name in the cell c, which recovers it by
// itself. It also returns the class of its network.
func (w *world) byItself(ctx context.Context, name string, c *cell) (*computev1alpha1.Machine, *networkingv1alpha1.NetworkAttachmentClass, error) {
	class, err := w.delegated(ctx, name, smallVM)
	if err != nil {
		return nil, nil, err
	}
	network := &networkingv1alpha1.NetworkAttachmentClass{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, network); err != nil {
		return nil, nil, err
	}
	if err := w.volume(ctx, name); err != nil {
		return nil, nil, err
	}
	m := w.machine(name, []*cell{c}, withVolume(name), ofClass(class))
	return m, network, w.create(ctx, m)
}

// recoversByItself loses the host of the delegated Machine m of the cell c, and waits until
// the cell runs it on another one. It asks central nothing, and returns the lost host.
func (w *world) recoversByItself(ctx context.Context, m *computev1alpha1.Machine, c *cell) (*sim.Host, error) {
	old, err := w.execution(ctx, c, m)
	if err != nil {
		return nil, err
	}
	var h *sim.Host
	for _, host := range c.Hosts() {
		if host.Name() == old.Spec.HostRef.Name {
			h = host
		}
	}
	if h == nil {
		return nil, fmt.Errorf("the cell %s has no host %s", c.Name(), old.Spec.HostRef.Name)
	}
	w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, h) })
	if err := h.Kill(ctx); err != nil {
		return nil, err
	}
	since := time.Now()
	if err := w.await(ctx, fmt.Sprintf("%s runs the VM of %s on another host than %s, which is lost", c.Name(), m.Name, h.Name()), func() error {
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		if x.UID == old.UID || x.Spec.HostRef == nil || x.Spec.HostRef.Name == h.Name() || !running(x) {
			return errors.New(line(x))
		}
		return nil
	}, w.in(c, "get machineinstances,volumeattachments,networkattachments,fences -o yaml"), w.in(c, "-n "+runtimev1alpha1.DefaultElectionNamespace+" get leases")); err != nil {
		return nil, err
	}
	note(ctx, "%s: the VM ran again %.0f s after its host was gone", m.Name, time.Since(since).Seconds())
	return h, nil
}
