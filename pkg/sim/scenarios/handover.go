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
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// handOver is the check of one live migration between cells, all the while: at most one
// host runs the VM, at most one may write to its disk, and who says that it has the Machine (status.responsible) fits that.
// It asks the hosts' machine runtimes themselves. Once anything showed that the cell to has
// the Machine, the cell from neither runs it nor says that it is its own.
type handOver struct {
	w        *world
	m        *computev1alpha1.Machine
	from, to *cell
	stop     func()
	done     chan struct{}

	mu sync.Mutex
	// dead are the hosts whose VMs are to count as gone (see lose).
	dead map[string]bool
	// arrived is what showed first that the cell to has the Machine.
	arrived string
	// said is who had the Machine, as central said one after the other.
	said []string
	// wrong is what broke the rules, the first of each of kinds.
	wrong error
	kinds []string
	// looks counts the looks at all hosts, and gap is the longest time without one.
	looks int
	gap   time.Duration
}

// watchHandOver begins the check for m, which runs in the cell from. end ends it.
func (w *world) watchHandOver(ctx context.Context, m *computev1alpha1.Machine, from, to *cell) (*handOver, error) {
	ctx, stop := context.WithCancel(ctx)
	h := &handOver{w: w, m: m.DeepCopy(), from: from, to: to, stop: stop, done: make(chan struct{}), dead: map[string]bool{}}
	w.atTheEnd(func(context.Context) error { stop(); return nil })
	if err := w.follow(ctx, w.central, func() client.ObjectList { return &computev1alpha1.MachineList{} }, func(o client.Object) {
		if o.GetUID() == m.UID {
			h.central(ctx, o.(*computev1alpha1.Machine))
		}
	}, func(error) bool { return ctx.Err() != nil }); err != nil {
		stop()
		return nil, err
	}
	go func() {
		defer close(h.done)
		last := time.Now()
		for ctx.Err() == nil {
			h.look(ctx)
			now := time.Now()
			h.mu.Lock()
			h.looks++
			h.gap = max(h.gap, now.Sub(last))
			h.mu.Unlock()
			last = now
			time.Sleep(10 * time.Millisecond)
		}
	}()
	return h, nil
}

// lose says that the hosts lost their power: what the simulated runtime of a killed host
// still runs does not count any more. Call it before the first of them is killed.
func (h *handOver) lose(hosts ...*sim.Host) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, host := range hosts {
		h.dead[host.Name()] = true
	}
}

// broken notes what is wrong, the first time for each format.
func (h *handOver) broken(format string, args ...any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Contains(h.kinds, format) {
		h.kinds = append(h.kinds, format)
		h.wrong = errors.Join(h.wrong, fmt.Errorf(format, args...))
	}
}

func (h *handOver) arrives(what string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.arrived == "" {
		h.arrived = what
	}
}

func (h *handOver) hasArrived() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.arrived
}

// central notes who has the Machine as central shows it. When the cells hand it over,
// central names the other cell only after that said so itself. When central had it, it names
// the cell that it gave a new range to, which has yet to start the VM.
func (h *handOver) central(ctx context.Context, m *computev1alpha1.Machine) {
	r := m.Status.Responsible
	if r == nil {
		return
	}
	says := r.Name
	if r.MovingTo != "" {
		says += "->" + r.MovingTo
	}
	h.mu.Lock()
	news := len(h.said) == 0 || h.said[len(h.said)-1] != says
	given := len(h.said) > 0 && h.said[len(h.said)-1] == "central"
	if news {
		h.said = append(h.said, says)
	}
	h.mu.Unlock()
	if news && r.Name == h.to.Name() {
		if claims, err := h.claims(ctx, h.to); err == nil && claims == "" && !given {
			h.broken("central says that %s has the Machine, and that cell does not say so", h.to.Name())
		}
		h.arrives("central's status.responsible")
	}
}

// claims is the assignment by which the cell c says that it has the Machine, "" if none.
func (h *handOver) claims(ctx context.Context, c *cell) (string, error) {
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := c.api.List(ctx, list, client.InNamespace(h.w.ns)); err != nil {
		return "", err
	}
	for _, i := range list.Items {
		if r := i.Status.Responsible; i.Spec.MachineRef.UID == h.m.UID && r != nil && r.Name == c.Name() {
			return i.Name, nil
		}
	}
	return "", nil
}

type liveOn struct {
	cell, host string
	epoch      int64
}

// running are the hosts that run the VM.
func (h *handOver) running(ctx context.Context) []liveOn {
	h.mu.Lock()
	dead := h.dead
	h.mu.Unlock()
	var all []liveOn
	for _, c := range []*cell{h.from, h.to} {
		for _, host := range c.Hosts() {
			runs, err := host.Running(ctx)
			h.mu.Lock()
			gone := dead[host.Name()]
			h.mu.Unlock()
			if err != nil || gone {
				continue
			}
			for _, r := range runs {
				if r.Machine == h.m.UID {
					all = append(all, liveOn{c.Name(), host.Name(), r.Epoch})
				}
			}
		}
	}
	return all
}

// look looks once. What it reads after something showed that the other cell has the
// Machine has to be so then; what it read before may be older.
func (h *handOver) look(ctx context.Context) {
	before := h.hasArrived()
	runs := h.running(ctx)
	if len(runs) > 1 {
		// The hosts were asked one after the other. Those that run it still ran it all
		// the time in between, so at once.
		again := h.running(ctx)
		runs = slices.DeleteFunc(runs, func(r liveOn) bool { return !slices.Contains(again, r) })
	}
	if len(runs) > 1 {
		h.broken("the VM runs more than once: %+v", runs)
	}
	if err := h.w.oneWriter(ctx); err != nil {
		h.broken("at most one host may write to a volume: %w", err)
	}
	from, errFrom := h.claims(ctx, h.from)
	to, errTo := h.claims(ctx, h.to)
	if before != "" {
		for _, r := range runs {
			if r.cell == h.from.Name() {
				h.broken("%s has the Machine (%s), and its VM runs on %s of %s", h.to.Name(), before, r.host, r.cell)
			}
		}
		if errFrom == nil && from != "" {
			h.broken("%s has the Machine (%s), and %s says of %s that it has it", h.to.Name(), before, h.from.Name(), from)
		}
	}
	for _, r := range runs {
		if r.cell == h.to.Name() {
			h.arrives("its VM runs on " + r.host)
		}
	}
	if errTo == nil && to != "" {
		h.arrives("its cell says so of " + to)
	}
}

// end ends the check. said is what central has to have said of who has the Machine, one
// after the other; what is in brackets may be missing, as central was away.
func (h *handOver) end(ctx context.Context, said ...string) error {
	look := []string{h.w.inCentral("get machine " + h.m.Name + " -o yaml"), h.w.in(h.from, "get machineinstances -o yaml"), h.w.in(h.to, "get machineinstances -o yaml")}
	last := said[len(said)-1]
	err := h.w.await(ctx, "central says that "+last+" has the Machine "+h.m.Name+" (status.responsible)", func() error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.wrong == nil && (len(h.said) == 0 || h.said[len(h.said)-1] != last) {
			return fmt.Errorf("it said %q", h.said)
		}
		return nil
	}, look...)
	h.stop()
	<-h.done
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.wrong != nil {
		return h.w.unexpected("one cell at a time has the Machine "+h.m.Name+", and at most one host runs its VM", h.wrong, 0, look...)
	}
	if err != nil {
		return err
	}
	if !fits(h.said, said) {
		return h.w.unexpected(fmt.Sprintf("central says %q one after the other of who has the Machine %s", said, h.m.Name), fmt.Errorf("it said %q", h.said), 0, look...)
	}
	if h.looks < 10 {
		return errors.New("the hosts were hardly looked at")
	}
	note(ctx, "%s: at most one host ran the VM in %d looks, at most %s apart; central said %s", h.m.Name, h.looks, h.gap.Round(time.Millisecond), strings.Join(h.said, ", "))
	return nil
}

// fits reports whether seen is want, whose entries in brackets may be missing.
func fits(seen, want []string) bool {
	for _, next := range want {
		name, may := strings.CutPrefix(next, "[")
		name = strings.TrimSuffix(name, "]")
		if len(seen) > 0 && seen[0] == name {
			seen = seen[1:]
		} else if !may {
			return false
		}
	}
	return len(seen) == 0
}
