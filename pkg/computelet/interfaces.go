// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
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

// hasCard reports whether machine has iface of its instance (isCard).
func (n networks) hasCard(machine *machinev1alpha1.Machine, iface runtimev1alpha1.InstanceInterface) bool {
	return slices.ContainsFunc(machine.GetInterfaces(), func(card *machinev1alpha1.Interface) bool { return n.isCard(card, iface) })
}

// leftover are the cards of machine that inst names no more.
func (n networks) leftover(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) []*machinev1alpha1.Interface {
	return slices.DeleteFunc(slices.Clone(machine.GetInterfaces()), func(card *machinev1alpha1.Interface) bool {
		return slices.ContainsFunc(inst.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return n.isCard(card, i) })
	})
}

// differ is how the interfaces of machine differ from inst's, and why: "" if they do not, or
// if no guest will go on in machine. The target of a live migration has inst's, and the
// memory of the guest knows those of machine, so it goes on only with these. late is what a
// new interface waits for, by its name, as far as it is known (onTheWay). One that is in it
// counts as not there, also if machine lists it: the call for it has no known outcome.
func (n networks) differ(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine, late map[string]string) (reason, message string) {
	if machine == nil || machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
		return "", ""
	}
	var says []string
	if left := n.leftover(inst, machine); len(left) > 0 {
		reason = runtimev1alpha1.ReasonInterfaceStillPlugged
		says = append(says, fmt.Sprintf("the guest has not let go of the card of interface %s, which was removed", cardNames(left)))
	}
	for _, i := range inst.Spec.Interfaces {
		why := late[i.Name]
		if why == "" && n.hasCard(machine, i) {
			continue
		}
		reason = runtimev1alpha1.ReasonInterfaceNotPlugged
		switch {
		case why != "":
			why = " yet: " + why
		case machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_STOPPED:
			why = ", which comes with its next start"
		default:
			why = " yet"
		}
		says = append(says, fmt.Sprintf("the VM does not have interface %s%s", i.Name, why))
	}
	return reason, strings.Join(says, "; ")
}

// sayInterfaces writes InterfacesPlugged of inst by what machine has, and returns its message,
// "" if it has what inst names and nothing else. nets has every grant copy of inst, and late is
// as for differ. last: the pass is through. Before that it does not know what a new
// interface waits for, and leaves what was said of it.
func (r *instanceReconciler) sayInterfaces(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nets networks, machine *machinev1alpha1.Machine, late map[string]string, last bool) (string, error) {
	reason, message := nets.differ(inst, machine, late)
	if machine != nil {
		for _, name := range slices.Sorted(maps.Keys(nets)) {
			na := nets[name]
			if na.DeletionTimestamp.IsZero() || !removed(inst, na) || !r.cardMayCome(inst, na) {
				continue
			}
			reason = cmp.Or(reason, runtimev1alpha1.ReasonInterfaceStillPlugged)
			message = strings.TrimPrefix(message+fmt.Sprintf("; interface %s was removed, and a call that plugs its card may still come: the machine runtime did not answer it", na.Spec.Interface), "; ")
		}
	}
	if said := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionInterfacesPlugged); !last && said != nil && said.Reason == reason {
		return message, nil
	}
	return message, r.setWhileFalse(ctx, inst, InterfacesFieldManager, runtimev1alpha1.ConditionInterfacesPlugged, reason, message)
}

// cardMayCome reports whether an AttachInterface of the interface of the grant copy na, of
// inst, has no known outcome and may still take effect. It names a device of this host, which
// may be another customer's once the interface was detached. So a removed interface goes off
// the network only after a DetachInterface that was answered OK: the runtime refuses the call
// from then on.
func (r *instanceReconciler) cardMayCome(inst *runtimev1alpha1.MachineInstance, na *runtimev1alpha1.NetworkAttachment) bool {
	ref, err := MachineRef(inst)
	if err != nil {
		return false // no call was made
	}
	_, mayCome := r.journal.openPlug(JournalAttachInterface, ref, na.Spec.Interface, na.BackendAttachmentID())
	return mayCome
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
// network after ejectTime all the same, unless the call that plugs it may still come
// (cardMayCome). The guest is asked again until the card is out,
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
// look at the removed ones again, 0 if none is left. nets are all grant copies.
func (r *instanceReconciler) releaseRemoved(ctx context.Context, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine, unread bool) (nets networks, gone []string, again time.Duration, err error) {
	list := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(inst.Namespace)); err != nil {
		return nil, nil, 0, fmt.Errorf("listing grant copies: %w", err)
	}
	nets = networks{}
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
	over := machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED
	if !over {
		// A call without an answer does not put off the cut.
		limit := r.callTimeout
		for _, na := range copies {
			limit = min(limit, max(left(na), time.Second))
		}
		cctx, cancel := context.WithTimeout(ctx, limit)
		machine, err = r.unplugRemoved(cctx, inst, nets, machine)
		cancel()
		if err != nil {
			return nil, nil, 0, err
		}
	} else {
		machine = nil // no guest will go on in it
	}
	if !unread && !Held(inst) {
		// Before anything goes off the network, so that it is said from the first moment on
		// at which the grants alone would let the VM move live.
		if _, err := r.sayInterfaces(ctx, inst, nets, machine, nil, false); err != nil {
			return nil, nil, 0, err
		}
	}
	cards := nets.leftover(inst, machine)
	if len(cards) > 0 {
		again = r.resync
	}
	soon := func(next time.Duration) {
		if again == 0 || next < again {
			again = next
		}
	}
	for _, na := range copies {
		listed := slices.ContainsFunc(cards, func(card *machinev1alpha1.Interface) bool {
			return card.GetName() == na.Spec.Interface && (card.GetAttachmentId() == "" || card.GetAttachmentId() == na.BackendAttachmentID())
		})
		// How long it takes already, and a second at first.
		age := max(ejectTime-left(na), time.Second)
		if wait := left(na); (unread || listed) && wait > 0 {
			soon(min(wait, age))
			continue
		}
		if !listed && !over && r.cardMayCome(inst, na) {
			soon(min(age, r.resync))
			continue
		}
		switch err := r.detach(ctx, inst, na.Spec.Interface, na); {
		case errors.Is(err, errPluginGone):
			gone = append(gone, problem(err, errPluginGone))
		case err != nil:
			return nil, nil, 0, err
		}
	}
	return nets, gone, again, nil
}

// unplugRemoved has the host take each card that inst names no more out of machine, and
// returns machine without those that are out. An interface is given up for good, so what the
// instance names is read past the cache: right after a start that may be behind machine.
// A card that machine lacks, and that a call may still plug, is taken out all the same: that
// ends the call (cardMayCome).
func (r *instanceReconciler) unplugRemoved(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nets networks, machine *machinev1alpha1.Machine) (*machinev1alpha1.Machine, error) {
	coming := func(inst *runtimev1alpha1.MachineInstance) (out []*machinev1alpha1.Interface) {
		for _, name := range slices.Sorted(maps.Keys(nets)) {
			na := nets[name]
			card := &machinev1alpha1.Interface{Name: na.Spec.Interface, AttachmentId: na.BackendAttachmentID()}
			if removed(inst, na) && r.cardMayCome(inst, na) && !slices.ContainsFunc(machine.GetInterfaces(), func(c *machinev1alpha1.Interface) bool {
				return c.GetName() == card.GetName() && c.GetAttachmentId() == card.GetAttachmentId()
			}) {
				out = append(out, card)
			}
		}
		return out
	}
	if len(nets.leftover(inst, machine))+len(coming(inst)) == 0 || MigrationHolds(inst, machine) {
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
	ref, err := MachineRef(inst)
	if err != nil {
		return machine, nil
	}
	machine = proto.CloneOf(machine)
	for _, card := range append(nets.leftover(live, machine), coming(live)...) {
		_, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.DetachInterface, &machinev1alpha1.DetachInterfaceRequest{
			Ref: ref, Name: card.GetName(), AttachmentId: card.GetAttachmentId()})
		if ignoreERINotFound(err) != nil {
			ctrl.LoggerFrom(ctx).Info("the card of a removed interface is still in the VM, or may still come", "interface", card.GetName(), "reason", err.Error())
			continue
		}
		if machine != nil {
			machine.Interfaces = slices.DeleteFunc(machine.Interfaces, func(c *machinev1alpha1.Interface) bool { return c == card })
		}
	}
	return machine, nil
}
