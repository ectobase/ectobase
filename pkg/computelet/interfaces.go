// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// ejectTime is how long an interface that the VM gave up stays on the network for the guest
// to let go of its card. Then it is cut off, whatever the guest does. This time does nothing
// else: the address is free, and another host goes on, only once the network plugin has said
// that the interface is off.
const ejectTime = 10 * time.Second

// networks are the grant copies of interfaces, by name.
type networks map[string]*runtimev1alpha1.NetworkAttachment

// isCard reports whether card, an interface of a machine, is iface of its instance: of that
// name and, where both say it, of that attachment. A name may come back with another one.
func (n networks) isCard(card *machinev1alpha1.Interface, iface runtimev1alpha1.InstanceInterface) bool {
	na := n[iface.AttachmentName]
	return card.GetName() == iface.Name && (na == nil || card.GetAttachmentId() == "" || card.GetAttachmentId() == na.BackendAttachmentID())
}

// leftover are the cards of machine that inst names no more.
func (n networks) leftover(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) []*machinev1alpha1.Interface {
	return slices.DeleteFunc(slices.Clone(machine.GetInterfaces()), func(card *machinev1alpha1.Interface) bool {
		return slices.ContainsFunc(inst.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return n.isCard(card, i) })
	})
}

// differ is how the interfaces of machine differ from inst's, and why: "" if they do not, or
// if no guest will go on in machine. The target of a live migration has inst's, and the
// memory of the guest knows those of machine, so it goes on only with these.
func (n networks) differ(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) (reason, message string) {
	if machine == nil || machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
		return "", ""
	}
	var lacks, says []string
	for _, i := range inst.Spec.Interfaces {
		if !slices.ContainsFunc(machine.GetInterfaces(), func(card *machinev1alpha1.Interface) bool { return n.isCard(card, i) }) {
			lacks = append(lacks, i.Name)
		}
	}
	if left := n.leftover(inst, machine); len(left) > 0 {
		reason = runtimev1alpha1.ReasonInterfaceStillPlugged
		says = append(says, fmt.Sprintf("the guest has not let go of the card of interface %s, which was removed", cardNames(left)))
	}
	if len(lacks) > 0 {
		reason = runtimev1alpha1.ReasonInterfaceNotPlugged
		says = append(says, fmt.Sprintf("the VM does not have interface %s, which it gets only with its next epoch, for example when it moves", strings.Join(lacks, ", ")))
	}
	return reason, strings.Join(says, "; ")
}

func cardNames(cards []*machinev1alpha1.Interface) string {
	var out []string
	for _, c := range cards {
		out = append(out, c.GetName())
	}
	return strings.Join(out, ", ")
}

// releaseRemoved takes from inst, while it lives, each interface that it names no more:
// first its card from machine, then the interface off the network (Detach), and then the
// computelet's finalizer from its grant copy. machine is inst's as it was read, nil if the
// host has none. unread: nobody knows what the host has.
//
// A guest that runs lets go of a card after a while, or never. The interface goes off the
// network after ejectTime all the same. The guest is asked again until the card is out,
// which is at the latest once the VM is off, and no VM starts with such a card (realize):
// the device behind it is gone, and a hypervisor may refuse to start with it. Nothing is
// unplugged while a live migration holds the machine.
//
// A copy being deleted that the instance still names is not a removed interface: the instance
// waits for its grants (networkReady), and the finalizer stays until the instance releases. The
// cache suffices for the copies: one whose finalizer it has not seen yet enqueues the instance
// again once it does, and release reads past it.
//
// A removed interface whose plugin the host no longer serves stays held (errPluginGone)
// without stopping the pass: gone has a message for each (setPlugins). again is when to
// look at the removed ones again, 0 if none is left.
func (r *instanceReconciler) releaseRemoved(ctx context.Context, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine, unread bool) (gone []string, again time.Duration, err error) {
	list := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(inst.Namespace)); err != nil {
		return nil, 0, fmt.Errorf("listing grant copies: %w", err)
	}
	nets := networks{}
	var copies []*runtimev1alpha1.NetworkAttachment
	for i := range list.Items {
		na := &list.Items[i]
		nets[na.Name] = na
		if !na.DeletionTimestamp.IsZero() && removed(inst, na) {
			copies = append(copies, na)
		}
	}
	now := r.clock()
	// left is how long na may stay on the network for the guest's sake.
	left := func(na *runtimev1alpha1.NetworkAttachment) time.Duration {
		return min(ejectTime, na.DeletionTimestamp.Add(ejectTime).Sub(now))
	}
	if machine.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
		// A call without an answer does not put off the cut.
		limit := r.callTimeout
		for _, na := range copies {
			limit = min(limit, max(left(na), time.Second))
		}
		cctx, cancel := context.WithTimeout(ctx, limit)
		machine, err = r.unplugRemoved(cctx, inst, nets, machine)
		cancel()
		if err != nil {
			return nil, 0, err
		}
	} else {
		machine = nil // no guest will go on in it
	}
	if !unread && !Held(inst) {
		// Before anything goes off the network, so that it is said from the first moment on
		// at which the grants alone would let the VM move live.
		reason, message := nets.differ(inst, machine)
		if err := r.setWhileFalse(ctx, inst, InterfacesFieldManager, runtimev1alpha1.ConditionInterfacesPlugged, reason, message); err != nil {
			return nil, 0, err
		}
	}
	cards := nets.leftover(inst, machine)
	if len(cards) > 0 {
		again = r.resync
	}
	for _, na := range copies {
		in := unread || slices.ContainsFunc(cards, func(card *machinev1alpha1.Interface) bool {
			return card.GetName() == na.Spec.Interface && (card.GetAttachmentId() == "" || card.GetAttachmentId() == na.BackendAttachmentID())
		})
		if wait := left(na); in && wait > 0 {
			// After a second at first, and then each time after as long as it takes already.
			next := min(wait, max(ejectTime-wait, time.Second))
			if again == 0 || next < again {
				again = next
			}
			continue
		}
		switch err := r.detach(ctx, inst, na.Spec.Interface, na); {
		case errors.Is(err, errPluginGone):
			gone = append(gone, problem(err, errPluginGone))
		case err != nil:
			return nil, 0, err
		}
	}
	return gone, again, nil
}

// unplugRemoved has the host take each card that inst names no more out of machine, and
// returns machine without those that are out. An interface is given up for good, so what the
// instance names is read past the cache: right after a start that may be behind machine.
func (r *instanceReconciler) unplugRemoved(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nets networks, machine *machinev1alpha1.Machine) (*machinev1alpha1.Machine, error) {
	if len(nets.leftover(inst, machine)) == 0 || MigrationHolds(inst, machine) {
		return machine, nil
	}
	live := &runtimev1alpha1.MachineInstance{}
	if err := r.reader.Get(ctx, client.ObjectKeyFromObject(inst), live); apierrors.IsNotFound(err) {
		return machine, nil
	} else if err != nil {
		return nil, fmt.Errorf("reading the instance to unplug a removed interface: %w", err)
	}
	if live.UID != inst.UID {
		return machine, nil
	}
	machine = proto.CloneOf(machine)
	for _, card := range nets.leftover(live, machine) {
		_, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.DetachInterface, &machinev1alpha1.DetachInterfaceRequest{
			Ref: machine.GetRef(), Name: card.GetName(), AttachmentId: card.GetAttachmentId()})
		if ignoreERINotFound(err) != nil {
			ctrl.LoggerFrom(ctx).Info("the card of a removed interface is still in the VM", "interface", card.GetName(), "reason", err.Error())
			continue
		}
		machine.Interfaces = slices.DeleteFunc(machine.Interfaces, func(c *machinev1alpha1.Interface) bool { return c == card })
	}
	return machine, nil
}

// interfacesDiffer is the message of networks.differ for a machine about to be migrated.
func interfacesDiffer(nets networks, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) string {
	_, message := nets.differ(inst, machine)
	return message
}
