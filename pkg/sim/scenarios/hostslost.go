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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var hostsLost = withLoss("hosts-lost",
	"More than half of the hosts of a cell are cut off, some seconds apart. Nobody is recovered or cut off, not even on the first of them, whoever recovers it: central or the cell. Each Machine says why. Once half of the hosts work again, it goes on by itself: what is on the hosts that stay away is recovered, and the VMs of the others never stopped. Nobody takes the host that returned for lost any more: a VM that is rescheduled there moves as planned.",
	func(ctx context.Context, w *world) error {
		l, err := w.manyLost(ctx)
		if err != nil {
			return err
		}
		for _, h := range l.cut {
			if err := w.waiting(ctx, l, h); err != nil {
				return err
			}
		}
		back, away := l.cut[len(l.cut)-1], l.cut[:len(l.cut)-1]
		if err := back.Resume(ctx); err != nil {
			return err
		}
		for _, h := range away {
			if err := w.elsewhere(ctx, l.cell, h, l.on[h.Name()]...); err != nil {
				return fmt.Errorf("the host %s is back, and half of the hosts work:\n%w", back.Name(), err)
			}
		}
		if err := w.inService(ctx, l.cell, back); err != nil {
			return err
		}
		for _, h := range l.cell.Hosts() {
			if !slices.Contains(away, h) {
				if err := w.untouched(ctx, l.cell, h, l.on[h.Name()]...); err != nil {
					return fmt.Errorf("the Machines of %s were recovered:\n%w", hostNames(away), err)
				}
			}
		}
		return w.takenForWorking(ctx, l, back)
	}, FourHosts, Delegation)

// takenForWorking waits until central has forgotten that the host h of l, which returned,
// was lost, and reschedules the Machine there that central recovers: it moves as from any
// host that works, and h and its other Machine are not touched.
func (w *world) takenForWorking(ctx context.Context, l *lostHosts, h *sim.Host) error {
	for _, m := range l.on[h.Name()] {
		if err := w.recoveryIsOver(ctx, m); err != nil {
			return fmt.Errorf("the host %s returned:\n%w", h.Name(), err)
		}
	}
	m, other := l.on[h.Name()][0], l.on[h.Name()][1]
	name := copyName(m.Name, 1)
	if err := w.await(ctx, "central has no request to recover "+name+", whose host returned", func() error {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := w.central.Get(ctx, w.key(name), inst); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil {
			return errors.New(condition(inst.Status.Conditions, c.Type))
		}
		return nil
	}, w.inCentral("get machineinstance "+name+" -o yaml")); err != nil {
		return err
	}
	if err := w.annotate(ctx, w.central, m, computev1alpha1.AnnotationReschedule, "after the return"); err != nil {
		return err
	}
	if err := w.elsewhere(ctx, l.cell, h, m); err != nil {
		return fmt.Errorf("an operator rescheduled the Machine %s, whose host returned:\n%w", m.Name, err)
	}
	if err := w.notCutOff(ctx, l.cell, m); err != nil {
		return fmt.Errorf("an operator rescheduled the Machine %s, whose host returned:\n%w", m.Name, err)
	}
	return w.untouched(ctx, l.cell, h, other)
}

var hostsLostOrder = withLoss("hosts-lost-order",
	"More than half of the hosts of a cell are cut off, and nobody is recovered. An operator reschedules one Machine of a host, first one that central recovers, then one that its cell does. Only that one goes on elsewhere: the other Machine of its host waits on, as those of the other hosts do. Once the Hosts that do not come back are deleted, the rest is recovered too. A Machine that the cell runs may first need an operator's word that its deleted host is off: the cell knows no address of that host any more.",
	func(ctx context.Context, w *world) error {
		l, err := w.manyLost(ctx)
		if err != nil {
			return err
		}
		c := l.cell
		for i, h := range l.cut[:2] {
			if err := w.waiting(ctx, l, h); err != nil {
				return err
			}
			order := l.on[h.Name()][i]
			if err := w.annotate(ctx, w.central, order, computev1alpha1.AnnotationReschedule, "power cut"); err != nil {
				return err
			}
			if err := w.elsewhere(ctx, c, h, order); err != nil {
				return fmt.Errorf("an operator rescheduled the Machine %s:\n%w", order.Name, err)
			}
			l.on[h.Name()] = []*computev1alpha1.Machine{l.on[h.Name()][1-i]}
			for _, lost := range l.cut {
				if err := w.waiting(ctx, l, lost); err != nil {
					return fmt.Errorf("an operator rescheduled only the Machine %s, of the host %s:\n%w", order.Name, h.Name(), err)
				}
			}
		}

		gone, last := l.cut[:2], l.cut[2]
		for _, h := range gone {
			if err := c.api.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.Name()}}); err != nil {
				return err
			}
			// The cell knows nothing of its VMs any more, so if it does come back nobody
			// ends them: it has to boot.
			w.atTheEnd(h.Reboot)
		}
		var byWord []func() error
		for _, h := range l.cut {
			for _, m := range l.on[h.Name()] {
				if h != last && m.Spec.MachineClassRef.Name == l.itself {
					byWord = append(byWord, func() error { return w.onceItsHostIsOff(ctx, c, h, m) })
				} else if err := w.elsewhere(ctx, c, h, m); err != nil {
					return fmt.Errorf("the Hosts %s were deleted, and of those left only %s is lost:\n%w", hostNames(gone), last.Name(), err)
				}
			}
		}
		for _, recovered := range byWord {
			if err := recovered(); err != nil {
				return fmt.Errorf("the Hosts %s were deleted:\n%w", hostNames(gone), err)
			}
		}
		return nil
	}, FourHosts, Delegation)

// lostHosts is a cell of which more than half of the hosts are lost.
type lostHosts struct {
	cell *cell
	// cut are the hosts that are lost, the first one first.
	cut []*sim.Host
	// on are the Machines of each host, one that central recovers and one that its cell
	// recovers. An ordered one is taken out.
	on map[string][]*computev1alpha1.Machine
	// itself is the class of those that their cell recovers.
	itself string
}

// onceItsHostIsOff checks that m, which the cell c runs and whose Host h was deleted, says
// that somebody has to confirm that h is off, and that no other host runs it before. Then
// it does so as an operator, and m goes on. A backend that cuts off m's attachments without
// an address needs no word.
func (w *world) onceItsHostIsOff(ctx context.Context, c *cell, h *sim.Host, m *computev1alpha1.Machine) error {
	const confirmed = runtimev1alpha1.AnnotationHostExclusionConfirmed
	f, asks := &runtimev1alpha1.Fence{}, false
	if err := w.await(ctx, "the Machine "+m.Name+" says that the exclusion of its deleted host "+h.Name()+" is to be confirmed, or is recovered", func() error {
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		if m.Status.State == computev1alpha1.MachineStateRunning && m.Status.Host != "" && m.Status.Host != h.Name() {
			return nil
		}
		r := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
		if r == nil || r.Status != metav1.ConditionFalse || r.Reason != computev1alpha1.ReasonFencing || !strings.Contains(r.Message, confirmed) {
			return fmt.Errorf("%s; %s", machineLine(m), condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
		}
		fences := &runtimev1alpha1.FenceList{}
		if err := c.api.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
			return err
		}
		i := slices.IndexFunc(fences.Items, func(f runtimev1alpha1.Fence) bool { return f.Spec.MachineRef.UID == m.UID })
		if i < 0 || !strings.Contains(r.Message, fences.Items[i].Name) {
			return fmt.Errorf("the cell has no Fence that the message names: %s", r.Message)
		}
		*f, asks = fences.Items[i], true
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"), w.in(c, "get machineinstances,fences -o yaml")); err != nil {
		return err
	}
	if asks {
		if err := w.ranNowhereElse(ctx, &uncut{cell: c, host: h, machines: []*computev1alpha1.Machine{m}}); err != nil {
			return err
		}
		if err := w.annotate(ctx, c.api, f, confirmed, "disconnected"); err != nil {
			return err
		}
	}
	return w.elsewhere(ctx, c, h, m)
}

// manyLost puts two Machines on each host of a cell, and cuts off more than half of the
// hosts, some seconds apart, until the cell declared each of them lost.
func (w *world) manyLost(ctx context.Context) (*lostHosts, error) {
	c := w.cells[0]
	hosts := c.Hosts()
	l := &lostHosts{cell: c, cut: hosts[:len(hosts)/2+1], on: map[string][]*computev1alpha1.Machine{}}
	// Time enough for a recovery between the first host that is declared Lost and the
	// last one.
	const apart = 3 * time.Second
	if err := errors.Join(w.offlineOnly(ctx), w.gracePeriod(ctx, c, time.Duration(len(hosts))*apart)); err != nil {
		return nil, err
	}
	size := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("512Mi")}
	central, err := w.class(ctx, "central", size)
	if err != nil {
		return nil, err
	}
	itself, err := w.delegated(ctx, "itself", size)
	if err != nil {
		return nil, err
	}
	l.itself = itself
	most, err := w.more(ctx, c, false)
	if err != nil {
		return nil, err
	}
	filler, err := w.class(ctx, "filler", most)
	if err != nil {
		return nil, err
	}
	// A third Machine beside two leaves no room for the next ones, until all are placed.
	var fillers []*computev1alpha1.Machine
	for i := range hosts {
		for _, class := range []string{central, itself} {
			name := fmt.Sprintf("%s-%d", strings.TrimPrefix(class, w.ns+"-"), i)
			if err := w.volume(ctx, name); err != nil {
				return nil, err
			}
			m := w.machine(name, w.cells[:1], withVolume(name), ofClass(class))
			if err := w.create(ctx, m); err != nil {
				return nil, err
			}
			l.on[m.Status.Host] = append(l.on[m.Status.Host], m)
		}
		m := w.machine(fmt.Sprintf("filler-%d", i), w.cells[:1], ofClass(filler))
		if err := w.create(ctx, m); err != nil {
			return nil, err
		}
		fillers = append(fillers, m)
	}
	if err := w.remove(ctx, fillers...); err != nil {
		return nil, err
	}
	for _, h := range hosts {
		if on := l.on[h.Name()]; len(on) != 2 || on[0].Spec.MachineClassRef.Name != central || on[1].Spec.MachineClassRef.Name != itself {
			return nil, w.unexpected("one Machine of each class on "+h.Name(), fmt.Errorf("there are %d Machines", len(on)), 0, w.in(c, "get machineinstances -o wide"))
		}
	}

	for i, h := range l.cut {
		if i > 0 {
			select {
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			case <-time.After(apart):
			}
		}
		w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, h) })
		if err := h.Pause(ctx); err != nil {
			return nil, err
		}
	}
	for _, h := range l.cut {
		if err := w.await(ctx, "the cell declares the host "+h.Name()+" lost", func() error { return w.lost(ctx, c, h) }, w.in(c, "get host "+h.Name()+" -o yaml")); err != nil {
			return nil, err
		}
	}
	return l, nil
}

func hostNames(hosts []*sim.Host) string {
	var out []string
	for _, h := range hosts {
		out = append(out, h.Name())
	}
	return strings.Join(out, ", ")
}

// gracePeriod sets the host grace period of c for the scenario.
func (w *world) gracePeriod(ctx context.Context, c *cell, d time.Duration) error {
	cfg := &runtimev1alpha1.CellConfiguration{}
	if err := c.api.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); err != nil {
		return err
	}
	set := func(ctx context.Context, d time.Duration) error {
		return c.api.Patch(ctx, cfg, client.RawPatch(mergePatch, fmt.Appendf(nil, `{"spec":{"hostGracePeriod":%q}}`, d)))
	}
	was := cfg.Spec.HostGracePeriod.Duration
	w.atTheEnd(func(ctx context.Context) error { return set(ctx, was) })
	return set(ctx, d)
}

// waiting checks that the Machines of the lost host h run on there and are not cut off,
// and waits until each says that its cell recovers nobody, for the loss of how many
// hosts, and what an operator can do.
func (w *world) waiting(ctx context.Context, l *lostHosts, h *sim.Host) error {
	if err := w.untouched(ctx, l.cell, h, l.on[h.Name()]...); err != nil {
		return err
	}
	for _, m := range l.on[h.Name()] {
		if err := w.await(ctx, "the Machine "+m.Name+" says that its recovery waits, as so many hosts are lost, and the ways out", func() error {
			if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
				return err
			}
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
			if m.Status.Epoch != 1 || c == nil || c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonHostsLost ||
				!strings.Contains(c.Message, fmt.Sprintf("%d of the cell's %d hosts", len(l.cut), len(l.cell.Hosts()))) ||
				!strings.Contains(c.Message, "delete their Host objects") || !strings.Contains(c.Message, "a new value of "+computev1alpha1.AnnotationReschedule) {
				return fmt.Errorf("%s; %s", machineLine(m), condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml")); err != nil {
			return err
		}
	}
	return nil
}

// untouched checks that nobody cut off machines, and that each is at its first epoch and
// execution, on the host h of c.
func (w *world) untouched(ctx context.Context, c *cell, h *sim.Host, machines ...*computev1alpha1.Machine) error {
	if err := w.notCutOff(ctx, c, machines...); err != nil {
		return err
	}
	for _, m := range machines {
		executions := m.Status.ExecutionEpoch
		if err := w.runs(ctx, m, 1); err != nil {
			return err
		}
		if m.Status.Host != h.Name() || m.Status.ExecutionEpoch != executions {
			return w.unexpected("the Machine "+m.Name+" runs on "+h.Name()+" at its first execution", fmt.Errorf("%s, execution epoch %d instead of %d", machineLine(m), m.Status.ExecutionEpoch, executions), 0, w.inCentral("get machine "+m.Name+" -o yaml"))
		}
	}
	return nil
}

// notCutOff checks that neither central nor c has a Fence of machines.
func (w *world) notCutOff(ctx context.Context, c *cell, machines ...*computev1alpha1.Machine) error {
	for _, api := range []client.Client{w.central, c.api} {
		fences := &runtimev1alpha1.FenceList{}
		if err := api.List(ctx, fences, client.InNamespace(w.ns)); err != nil {
			return err
		}
		for i := range fences.Items {
			if f := &fences.Items[i]; slices.ContainsFunc(machines, func(m *computev1alpha1.Machine) bool { return f.Spec.MachineRef.UID == m.UID }) {
				return w.unexpected("nobody cuts off the Machine "+f.Spec.MachineRef.Name, errors.New(line(f)), 0, w.inCentral("get fences -o yaml"), w.in(c, "get fences -o yaml"))
			}
		}
	}
	return nil
}

// elsewhere waits until machines run on another host than from.
func (w *world) elsewhere(ctx context.Context, c *cell, from *sim.Host, machines ...*computev1alpha1.Machine) error {
	for _, m := range machines {
		if err := w.await(ctx, "the Machine "+m.Name+" runs on another host than "+from.Name(), func() error {
			if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
				return err
			}
			if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Host == "" || m.Status.Host == from.Name() {
				return fmt.Errorf("%s; %s", machineLine(m), condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
			}
			return nil
		}, w.inCentral("get machine "+m.Name+" -o yaml"), w.in(c, "get machineinstances,fences,hosts -o yaml")); err != nil {
			return err
		}
	}
	return nil
}
