//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var uncutHost = withLoss("uncut-host",
	"The network of some VMs cannot cut off a lost host. They stay off, or run on there, until the host is back: nobody starts them elsewhere or cuts off their disks, also if another VM of the host is recovered. A host that was only away keeps them, and drops only the VM that was recovered. After a reboot they start again by themselves. If the host never comes back, an operator orders the recovery, which cuts off the disks, and confirms that the host is off. Until then nothing starts elsewhere, also if the order comes before anybody noticed the loss.",
	func(ctx context.Context, w *world) error {
		class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: w.ns + "-fenced"},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: sim.FlatNetworkPlugin, HostFencing: networkingv1alpha1.HostFencingRequired}}
		if err := w.central.Create(ctx, class); err != nil {
			return err
		}
		w.classes = append(w.classes, class)
		central, err := w.class(ctx, "recovers", smallVM)
		if err != nil {
			return err
		}
		itself, err := w.class(ctx, "itself", corev1.ResourceList{corev1.ResourceCPU: *quantity(1), corev1.ResourceMemory: resource.MustParse("1Gi")})
		if err != nil {
			return err
		}
		flat := func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.ClassName = class.Name }
		c := w.cells[0]
		h := c.Hosts()[0]
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, h) })

		for _, round := range []struct {
			name string
			// neighbour: a third Machine, whose network can cut off the host.
			neighbour  bool
			lose, back func(*sim.Host, context.Context) error
			then       func(context.Context, *uncut) error
			// unnoticed: then comes first, before anybody knows that the host is lost.
			unnoticed bool
		}{
			{"away", false, (*sim.Host).Pause, (*sim.Host).Resume, w.ranOn, false},
			{"beside", true, (*sim.Host).Pause, (*sim.Host).Resume, w.ranOn, false},
			{"rebooted", false, (*sim.Host).Kill, (*sim.Host).Reboot, w.beganAgain, false},
			{"unnoticed", false, (*sim.Host).Kill, (*sim.Host).Reboot, w.byHand, true},
			{"gone", false, (*sim.Host).Kill, nil, w.byHand, false},
		} {
			u := &uncut{cell: c, host: h}
			add := func(name string, options ...func(*computev1alpha1.Machine)) (*computev1alpha1.Machine, error) {
				name = round.name + "-" + name
				return w.machine(name, w.cells[:1], append(options, withVolume(name))...), w.volume(ctx, name)
			}
			first, err := add("central", ofClass(central), flat)
			if err != nil {
				return err
			}
			second, err := add("itself", ofClass(itself), flat)
			if err != nil {
				return err
			}
			u.machines = []*computev1alpha1.Machine{first, second}
			all := slices.Clone(u.machines)
			if round.neighbour {
				if u.neighbour, err = add("neighbour", ofClass(central)); err != nil {
					return err
				}
				all = append(all, u.neighbour)
			}
			if err := w.together(ctx, c, h, all...); err != nil {
				return err
			}

			if err := round.lose(h, ctx); err != nil {
				return err
			}
			then := func() error {
				if err := round.then(ctx, u); err != nil {
					return fmt.Errorf("%s, the host %s:\n%w", round.name, h.Name(), err)
				}
				return nil
			}
			if round.unnoticed {
				if err := then(); err != nil {
					return err
				}
			} else {
				if err := w.hostIsLost(ctx, u); err != nil {
					return err
				}
				if err := w.waitsForItsHost(ctx, u); err != nil {
					return fmt.Errorf("%s, while the host %s is lost:\n%w", round.name, h.Name(), err)
				}
			}
			if round.back != nil {
				if err := errors.Join(round.back(h, ctx), w.inService(ctx, c, h)); err != nil {
					return err
				}
			}
			if !round.unnoticed {
				if err := then(); err != nil {
					return err
				}
			}
			if round.back != nil { // or what is left of them goes at the end, once the host is back
				if err := w.remove(ctx, all...); err != nil {
					return err
				}
			}
		}
		return nil
	}, TwoHosts, Delegation)

// uncut are Machines on a host that their network cannot cut off.
type uncut struct {
	cell *cell
	host *sim.Host
	// machines are one that central recovers and one that its cell does.
	machines []*computev1alpha1.Machine
	// neighbour is on the host too, and its network can. It may be nil.
	neighbour *computev1alpha1.Machine
}

func (w *world) hostIsLost(ctx context.Context, u *uncut) error {
	return w.await(ctx, "the host "+u.host.Name()+" is Lost", func() error { return w.lost(ctx, u.cell, u.host) }, w.in(u.cell, "get host "+u.host.Name()+" -o yaml"))
}

// together creates machines on the host h of c: no other one takes them.
func (w *world) together(ctx context.Context, c *cell, h *sim.Host, machines ...*computev1alpha1.Machine) error {
	others := slices.DeleteFunc(c.Hosts(), func(o *sim.Host) bool { return o.Name() == h.Name() })
	for _, o := range others {
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, o, false) })
		if err := w.setDrain(ctx, c, o, true); err != nil {
			return err
		}
	}
	for _, m := range machines {
		if err := w.create(ctx, m); err != nil {
			return err
		}
		if m.Status.Host != h.Name() {
			return w.unexpected("the Machine "+m.Name+" is on "+h.Name()+", as the other hosts are drained", errors.New(machineLine(m)), 0)
		}
	}
	for _, o := range others {
		if err := w.undrain(ctx, c, o); err != nil {
			return err
		}
	}
	return nil
}

// waitsForItsHost waits until each Machine of u says that it waits for its host, and what
// an operator can do, and until the neighbour, if any, runs elsewhere. Then it checks that
// nothing of them was cut off, and that no other host was asked to run one.
func (w *world) waitsForItsHost(ctx context.Context, u *uncut) error {
	says := func(m *computev1alpha1.Machine) error {
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonHostFencingUnavailable ||
			!strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=1") || !strings.Contains(c.Message, runtimev1alpha1.AnnotationHostExclusionConfirmed) {
			return fmt.Errorf("%s; %s", machineLine(m), condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
		}
		return nil
	}
	for _, m := range u.machines {
		if err := w.await(ctx, "the Machine "+m.Name+" says that it waits for its host, and the way out", func() error { return says(m) }, w.inCentral("get machine "+m.Name+" -o yaml")); err != nil {
			return err
		}
	}
	if u.neighbour != nil {
		if err := w.elsewhere(ctx, u.cell, u.host, u.neighbour); err != nil {
			return err
		}
		if err := w.untouched(ctx, u.cell, u.host, u.machines...); err != nil {
			return err
		}
		for _, m := range u.machines {
			if err := says(m); err != nil {
				return w.unexpected("the Machine "+m.Name+" waits for its host still, after the recovery of "+u.neighbour.Name, err, 0, w.inCentral("get machine "+m.Name+" -o yaml"))
			}
		}
	} else if err := w.untouched(ctx, u.cell, u.host, u.machines...); err != nil {
		return err
	}
	return w.ranNowhereElse(ctx, u)
}

// ranNowhereElse checks that no other host was asked to run a Machine of u.
func (w *world) ranNowhereElse(ctx context.Context, u *uncut) error {
	for _, h := range u.cell.Hosts() {
		if h.Name() == u.host.Name() {
			continue
		}
		runs, err := h.Runs(ctx)
		if err != nil {
			return err
		}
		for _, m := range u.machines {
			if slices.ContainsFunc(runs, func(r sim.Run) bool { return r.Machine == m.UID }) {
				return w.unexpected("only "+u.host.Name()+" runs the Machine "+m.Name, fmt.Errorf("%s was asked to run it", h.Name()), 0)
			}
		}
	}
	return nil
}

// ranOn: the host was only away, and its VMs never stopped. It drops only the neighbour,
// which was recovered.
func (w *world) ranOn(ctx context.Context, u *uncut) error {
	for _, m := range u.machines {
		if err := w.recoveryIsOver(ctx, m); err != nil {
			return err
		}
	}
	if u.neighbour != nil {
		if err := w.nothingOf(ctx, copyName(u.neighbour.Name, 1), u.cell); err != nil {
			return err
		}
	}
	if err := w.untouched(ctx, u.cell, u.host, u.machines...); err != nil {
		return err
	}
	runs, err := u.host.Runs(ctx)
	if err != nil {
		return err
	}
	for _, m := range u.machines {
		epochs := sets.New[int64]() // the runtime is asked for the same run again and again
		for _, r := range runs {
			if r.Machine == m.UID {
				epochs.Insert(r.Epoch)
			}
		}
		if len(epochs) != 1 {
			return w.unexpected("the VM of "+m.Name+" was started once", fmt.Errorf("at the epochs %v", sets.List(epochs)), 0)
		}
	}
	return w.ranNowhereElse(ctx, u)
}

// beganAgain: the VMs of the host are gone, as it said itself, and run at the next epoch,
// wherever there is room.
func (w *world) beganAgain(ctx context.Context, u *uncut) error {
	for _, m := range u.machines {
		first := m.Status.ExecutionEpoch
		if err := w.await(ctx, "the Machine "+m.Name+" runs at the next epoch", func() error {
			if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
				return err
			}
			if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Epoch == 1 && m.Status.ExecutionEpoch == first {
				return fmt.Errorf("%s, execution epoch %d; %s", machineLine(m), m.Status.ExecutionEpoch, condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml"), w.in(u.cell, "get machineinstances,hosts -o yaml")); err != nil {
			return err
		}
		if err := w.recoveryIsOver(ctx, m); err != nil {
			return err
		}
	}
	return w.notCutOff(ctx, u.cell, u.machines...)
}

func (w *world) recoveryIsOver(ctx context.Context, m *computev1alpha1.Machine) error {
	return w.await(ctx, "the Machine "+m.Name+" waits for nothing any more", func() error {
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		if meta.IsStatusConditionFalse(m.Status.Conditions, computev1alpha1.ConditionRecovery) {
			return errors.New(condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
		}
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"))
}

// byHand: the host is gone. An operator orders the recovery, maybe before anybody else
// knows of the loss: the disks are cut off, and only the network waits for the word that
// the host is off.
func (w *world) byHand(ctx context.Context, u *uncut) error {
	for _, m := range u.machines {
		if err := w.annotate(ctx, w.central, m, computev1alpha1.AnnotationRecover, "1"); err != nil {
			return err
		}
	}
	// That the loss is known then vouches for nothing either.
	for _, step := range []func(context.Context, *uncut) error{w.waitsForTheWord, w.hostIsLost, w.waitsForTheWord} {
		if err := step(ctx, u); err != nil {
			return err
		}
	}
	for _, m := range u.machines {
		f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: copyName(m.Name, 1)}}
		if err := w.annotate(ctx, w.central, f, runtimev1alpha1.AnnotationHostExclusionConfirmed, "powered off"); err != nil {
			return err
		}
	}
	return w.elsewhere(ctx, u.cell, u.host, u.machines...)
}

// waitsForTheWord waits until the Fence of each Machine of u cut off its disk and says that
// its network cannot do that, and checks that no other host was asked to run one. The
// storage cuts off by the address of the lost host, which the Fence does not have if it was
// made before central knew of the loss: then the disk waits for the same word.
func (w *world) waitsForTheWord(ctx context.Context, u *uncut) error {
	for _, m := range u.machines {
		f, look := &runtimev1alpha1.Fence{}, w.inCentral("get fence "+copyName(m.Name, 1)+" -o yaml")
		if err := w.await(ctx, "the disk of "+m.Name+" is cut off, and its network says that it cannot do that", func() error {
			if err := w.central.Get(ctx, w.key(copyName(m.Name, 1)), f); err != nil {
				return err
			}
			for _, e := range f.Spec.Enforcers {
				s := runtimev1alpha1.EnforcerStatus(f, e)
				asks := s != nil && s.Phase == runtimev1alpha1.FenceEnforcerFailed && s.ObservedGeneration == f.Generation && strings.Contains(s.Message, runtimev1alpha1.AnnotationHostExclusionConfirmed)
				if disk := e != sim.FlatNetworkPlugin; asks && (!disk || len(f.Spec.HostAddresses) == 0) || disk && runtimev1alpha1.Enforced(f, e) {
					continue
				}
				return errors.New(line(f))
			}
			if !f.Spec.HostExclusionRequired || len(f.Spec.Enforcers) != 2 {
				return errors.New(line(f))
			}
			return nil
		}, look); err != nil {
			return err
		}
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		if m.Status.Epoch != 1 {
			return w.unexpected("the Machine "+m.Name+" waits for the operator's word that the host is off", errors.New(machineLine(m)), 0, look)
		}
	}
	return w.ranNowhereElse(ctx, u)
}
