//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var twoNetworks = scenario("two-networks",
	"Machines run with an interface of a second network provider, and with one of each of the two: each provider and its plugin on the host have their own interface only. The second one cannot cut off a lost host.",
	func(ctx context.Context, w *world) error {
		flat := computev1alpha1.NetworkAttachmentSource{ClassName: sim.FlatNetworkClass}
		on := func(networks ...computev1alpha1.NetworkAttachmentSource) func(*computev1alpha1.Machine) {
			return func(m *computev1alpha1.Machine) {
				m.Spec.Interfaces = nil
				for i, n := range networks {
					m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{Name: fmt.Sprintf("eth%d", i), Attachment: *n.DeepCopy()})
				}
			}
		}

		second, both := w.machine("second", w.cells, on(flat)), w.machine("both", w.cells, on(w.network, flat))
		for _, m := range []*computev1alpha1.Machine{second, both} {
			if err := w.create(ctx, m); err != nil {
				return err
			}
			if err := w.eachHasItsOwn(ctx, m); err != nil {
				return err
			}
		}
		return nil
	})

// eachHasItsOwn checks that every interface of m is plugged into its VM, and that no part of
// a provider holds two of them.
func (w *world) eachHasItsOwn(ctx context.Context, m *computev1alpha1.Machine) error {
	_, h, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	holds := map[string]string{}
	for _, i := range m.Spec.Interfaces {
		a, err := w.attachment(ctx, m, i.Name)
		if err != nil {
			return err
		}
		if have, err := h.Devices(ctx); err != nil {
			return err
		} else if !slices.Contains(have, a.id) {
			return w.unexpected(fmt.Sprintf("the VM of %s on %s has the interface %s (%s)", m.Name, h.Name(), i.Name, a.id), fmt.Errorf("it has %v", have), 0)
		}
		// The backend is told where the interface is once the VM is there (NetworkRuntime.Commit),
		// so it may have it a moment later.
		var at place
		var backends, plugins []string
		if err := w.await(ctx, fmt.Sprintf("the provider of the interface %s of %s has it", i.Name, m.Name), func() error {
			all, err := w.holdings(ctx)
			if err != nil {
				return err
			}
			backends, plugins = holders(all, a.id)
			at = place{backend: len(backends) > 0, host: len(plugins) > 0, answers: w.whoAnswers(all, h, a.provider)}
			return at.missing()
		}); err != nil {
			return err
		}
		at.leaveOut(ctx, a)
		for _, part := range append(backends, plugins...) {
			if other := holds[part]; other != "" {
				return w.unexpected(fmt.Sprintf("the interfaces %s and %s of %s are of two providers", other, i.Name, m.Name), errors.New(part+" holds both"), 0)
			}
			holds[part] = i.Name
		}
	}
	return nil
}
