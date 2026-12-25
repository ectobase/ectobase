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

var sourceCellLost = withLoss("source-cell-lost",
	"A VM goes live to another cell, and its old cell is lost right after the guest left, before its host let go of the disk. Nobody starts the VM: the other cell cannot, and central waits for the operator's word that nothing of the lost cell runs. Then central decides, and the VM starts anew. The old cell never starts it again, not even once it is back.",
	func(ctx context.Context, w *world) error {
		m, err := w.mayGoLive(ctx)
		if err != nil {
			return err
		}
		from, to := w.cells[0], w.cells[1]
		_, old, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		if err := old.LoseAnswers(ctx, "DeleteMachine", 1000); errors.Is(err, sim.ErrExternal) {
			leaveOut(ctx, "not checked: the loss of the old cell, as the machine runtime is not simulated")
			return nil
		} else if err != nil {
			return err
		}
		w.atTheEnd(func(ctx context.Context) error { return old.LoseAnswers(ctx, "DeleteMachine", 0) })
		check, err := w.watchHandOver(ctx, m, from, to)
		if err != nil {
			return err
		}
		if err := w.drainAll(ctx, from); err != nil {
			return err
		}
		target, err := w.onItsWay(ctx, m, from, to, runtimev1alpha1.HandoverLeft)
		if err != nil {
			return err
		}
		assignment, prepared := copyName(m.Name, m.Status.Epoch), m.Status.DelegatedUpToEpoch+2

		// All of the cell goes at once: its hosts, and its way to central.
		w.atTheEnd(func(ctx context.Context) error {
			errs := []error{w.readmit(ctx, from)}
			for _, h := range from.Hosts() {
				errs = append(errs, w.returnHost(ctx, from, h))
			}
			return errors.Join(errs...)
		})
		check.lose(from.Hosts()...)
		for _, h := range from.Hosts() {
			if err := h.Kill(ctx); err != nil {
				return err
			}
		}
		if err := from.Disconnect(ctx); err != nil {
			return err
		}
		if err := old.LoseAnswers(ctx, "DeleteMachine", 0); err != nil {
			return err
		}
		if err := target.Resume(ctx); err != nil {
			return err
		}
		look := w.lookBetween(from, to)
		loss, cc := "", &computev1alpha1.ComputeCell{}
		if err := w.await(ctx, "central declares the cell "+from.Name()+" lost, and waits for the operator, as the Machine's migration says", func() error {
			if err := w.central.Get(ctx, client.ObjectKey{Name: from.Name()}, cc); err != nil {
				return err
			}
			if loss = computev1alpha1.LossID(cc); loss == "" {
				return errors.New(conditions(cc.Status.Conditions))
			}
			if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
				return err
			}
			if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration); c == nil || !strings.Contains(c.Message, computev1alpha1.AnnotationExclusionConfirmed+"="+loss) {
				return errors.New(machineLine(m) + "; " + condition(m.Status.Conditions, computev1alpha1.ConditionMigration))
			}
			return nil
		}, append(look, w.inCentral("get computecell "+from.Name()+" -o yaml"))...); err != nil {
			return err
		}
		// Long enough for the other cell to ask the storage several times.
		time.Sleep(5 * time.Second)
		if by := check.hasArrived(); by != "" {
			return w.unexpected("nobody has the VM before central decided", errors.New(to.Name()+" has it: "+by), 0, look...)
		}

		if err := w.annotate(ctx, w.central, cc, computev1alpha1.AnnotationExclusionConfirmed, loss); err != nil {
			return err
		}
		if err := w.startsAnew(ctx, m, to, prepared, look); err != nil {
			return fmt.Errorf("after the operator confirmed that nothing of the cell %s runs:\n%w", from.Name(), err)
		}
		if err := w.readmit(ctx, from); err != nil {
			return err
		}
		for _, h := range from.Hosts() {
			if err := w.returnHost(ctx, from, h); err != nil {
				return err
			}
		}
		if err := w.nothingOf(ctx, assignment, from); err != nil {
			return err
		}
		return check.end(ctx, from.Name(), "->"+to.Name(), "central", to.Name())
	}, TwoCells, Delegation)

// startsAnew waits until m runs in the cell c, at an epoch above the range that begins after
// the epoch prepared.
func (w *world) startsAnew(ctx context.Context, m *computev1alpha1.Machine, c *cell, prepared int64, look []string) error {
	return w.await(ctx, fmt.Sprintf("the VM of %s starts anew in %s, above the range that was prepared at epoch %d", m.Name, c.Name(), prepared), func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Epoch <= prepared+1 {
			return errors.New(machineLine(m) + "; " + conditions(m.Status.Conditions))
		}
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		if !running(x) || x.Spec.Epoch <= prepared+1000 {
			return errors.New(line(x))
		}
		return nil
	}, look...)
}

var tookOverHostLost = withLoss("new-host-lost",
	"A VM goes live to another cell, and the host that it came to is lost before that cell took the VM over. Central decides that nobody has the VM, and it starts anew on another host, though the lost one says nothing. Nothing of the move stays behind once that is back. Then the VM goes back live, and this time the host is lost right after the takeover: that cell starts the VM anew on another host of its own. The old cell never starts it again.",
	func(ctx context.Context, w *world) error {
		m, err := w.mayGoLive(ctx)
		if err != nil {
			return err
		}
		one, two := w.cells[0], w.cells[1]
		if err := w.lostBeforeTakeover(ctx, m, one, two); err != nil {
			return fmt.Errorf("the new host is lost before the takeover:\n%w", err)
		}
		for _, h := range one.Hosts() {
			if err := w.setDrain(ctx, one, h, false); err != nil {
				return err
			}
		}
		if err := w.lostAfterTakeover(ctx, m, two, one); err != nil {
			return fmt.Errorf("the new host is lost after the takeover:\n%w", err)
		}
		return nil
	}, TwoCells, TwoHosts, Delegation)

// lostBeforeTakeover drains the cell from. The host of the cell to that receives the VM of m,
// target, is lost once from gave the VM up, and before it said that it has the guest.
func (w *world) lostBeforeTakeover(ctx context.Context, m *computev1alpha1.Machine, from, to *cell) error {
	check, err := w.watchHandOver(ctx, m, from, to)
	if err != nil {
		return err
	}
	if err := w.drainAll(ctx, from); err != nil {
		return err
	}
	assignment, prepared := copyName(m.Name, m.Status.Epoch), m.Status.DelegatedUpToEpoch+2
	target, err := w.onItsWay(ctx, m, from, to, runtimev1alpha1.HandoverLeft)
	if err != nil {
		return err
	}
	w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, to, target) })
	check.lose(target)
	if err := target.Kill(ctx); err != nil {
		return err
	}
	if err := w.startsAnew(ctx, m, to, prepared, w.lookBetween(from, to)); err != nil {
		return err
	}
	if err := w.nothingOf(ctx, assignment, from); err != nil {
		return err
	}
	if err := w.nothingOf(ctx, copyName(m.Name, prepared)); err != nil {
		return err
	}
	// What the cell to has of it is held by the lost host.
	if err := w.returnHost(ctx, to, target); err != nil {
		return err
	}
	if err := w.nothingOf(ctx, copyName(m.Name, prepared), to); err != nil {
		return err
	}
	return check.end(ctx, from.Name(), "->"+to.Name(), "central", to.Name())
}

// lostAfterTakeover drains the cell from, and the host of the cell to that receives the VM
// of m is lost as soon as that cell has the VM.
func (w *world) lostAfterTakeover(ctx context.Context, m *computev1alpha1.Machine, from, to *cell) error {
	if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
		return err
	}
	check, err := w.watchHandOver(ctx, m, from, to)
	if err != nil {
		return err
	}
	if err := w.drainAll(ctx, from); err != nil {
		return err
	}
	look := w.lookBetween(from, to)
	assignment, next := copyName(m.Name, m.Status.Epoch), m.Status.DelegatedUpToEpoch+2
	var target *sim.Host
	if err := w.await(ctx, to.Name()+" took the VM of "+m.Name+" over", func() error {
		e, err := w.handover(ctx, to, copyName(m.Name, next), runtimev1alpha1.HandoverTookOver)
		if err != nil {
			return err
		}
		if e.HostRef == nil {
			return errors.New("on no host")
		}
		target = w.hostNamed(to, e.HostRef.Name)
		return nil
	}, look...); err != nil {
		return err
	}
	w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, to, target) })
	check.lose(target)
	if err := target.Kill(ctx); err != nil {
		return err
	}
	if err := w.await(ctx, "the VM of "+m.Name+" runs on another host of "+to.Name()+" than the lost "+target.Name(), func() error {
		if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
			return err
		}
		if m.Status.Epoch != next {
			return errors.New(machineLine(m))
		}
		x, err := w.execution(ctx, to, m)
		if err != nil {
			return err
		}
		if !running(x) || x.Spec.Epoch < next+2 || x.Spec.HostRef == nil || x.Spec.HostRef.Name == target.Name() {
			return errors.New(line(x))
		}
		return isGone(ctx, w.central, w.key(copyName(m.Name, next-1)), &runtimev1alpha1.MachineInstance{})
	}, look...); err != nil {
		return err
	}
	if err := w.nothingOf(ctx, assignment, from); err != nil {
		return err
	}
	return check.end(ctx, from.Name(), "->"+to.Name(), to.Name())
}
