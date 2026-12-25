//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var twoNetworks = scenario("two-networks",
	"Machines run with an interface of a second network provider, and with one of each of the two: each provider and its plugin on the host have their own interface only. The second one cannot cut off a lost host. A Machine whose class asks for that gets no grant and no place, and says why.",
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

		// The one that is refused comes first, so that it had time for a grant or a place
		// when the others run.
		class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: w.ns + "-fenced"},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: sim.FlatNetworkPlugin, HostFencing: networkingv1alpha1.HostFencingRequired}}
		if err := w.central.Create(ctx, class); err != nil {
			return err
		}
		w.classes = append(w.classes, class)
		refused := w.machine("asks-for-fencing", w.cells, on(computev1alpha1.NetworkAttachmentSource{ClassName: class.Name}))
		if err := w.central.Create(ctx, refused); err != nil {
			return err
		}
		says := func() error {
			if err := w.central.Get(ctx, w.key(refused.Name), refused); err != nil {
				return err
			}
			c := meta.FindStatusCondition(refused.Status.Conditions, computev1alpha1.ConditionNetworkReady)
			if c == nil || c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonHostFencingUnavailable {
				return errors.New(machineLine(refused))
			}
			return nil
		}
		const expected = "the Machine asks-for-fencing says that its network cannot cut off a lost host (NetworkReady is HostFencingUnavailable)"
		look := w.inCentral("get machine " + refused.Name + " -o yaml")
		if err := w.await(ctx, expected, says, look); err != nil {
			return err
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

		still := func() error {
			grants, insts := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.MachineInstanceList{}
			if err := w.central.List(ctx, grants, client.InNamespace(w.ns)); err != nil {
				return err
			}
			if err := w.central.List(ctx, insts, client.InNamespace(w.ns)); err != nil {
				return err
			}
			for _, g := range grants.Items {
				if g.Spec.ClassName == class.Name {
					return w.unexpected("the Machine "+refused.Name+" has no grant", errors.New(line(&g)), 0, w.inCentral("get networkattachments -o yaml"))
				}
			}
			for _, i := range insts.Items {
				if i.Spec.MachineRef.Name == refused.Name && (i.Spec.CellRef != nil || i.Status.Host != "") {
					return w.unexpected("the Machine "+refused.Name+" has no place", errors.New(line(&i)), 0, w.inCentral("get machineinstances -o yaml"))
				}
			}
			if err := says(); err != nil {
				return w.unexpected(expected, err, 0, look)
			}
			return nil
		}
		if err := still(); err != nil {
			return err
		}
		// Once more when the others are gone. Nothing else has central look at a refused
		// Machine again for a minute, so a change of it does.
		if err := w.annotate(ctx, w.central, refused, "sim.ectobase.dev/look", "again"); err != nil {
			return err
		}
		if err := w.remove(ctx, second, both); err != nil {
			return err
		}
		return still()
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
		id, err := w.attachment(ctx, m, i.Name)
		if err != nil {
			return err
		}
		if have, err := h.Devices(ctx); err != nil {
			return err
		} else if !slices.Contains(have, id) {
			return w.unexpected(fmt.Sprintf("the VM of %s on %s has the interface %s (%s)", m.Name, h.Name(), i.Name, id), fmt.Errorf("it has %v", have), 0)
		}
		parts, err := w.holders(ctx, []string{id})
		if err != nil {
			return err
		}
		if len(parts[id]) == 0 {
			leaveOut(ctx, "not checked: who holds %s of %s, as its provider does not say so", i.Name, m.Name)
		}
		for _, part := range parts[id] {
			if other := holds[part]; other != "" {
				return w.unexpected(fmt.Sprintf("the interfaces %s and %s of %s are of two providers", other, i.Name, m.Name), errors.New(part+" holds both"), 0)
			}
			holds[part] = i.Name
		}
	}
	return nil
}
