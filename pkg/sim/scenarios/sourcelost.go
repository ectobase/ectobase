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
	"k8s.io/apimachinery/pkg/api/resource"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var smallVM = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("256Mi")}

var sourceLost = withLoss("source-lost",
	"An offline move, and the host that the VM leaves is lost during it: the VM has stopped, and the host has not let go of its disk and its network. The host stays away. The VM starts in its next place by itself, inside the cell and in another cell, and the lost host is cut off. Once that is back, nothing of the VM is left on it.",
	func(ctx context.Context, w *world) error {
		class, err := w.class(ctx, "by-central", smallVM)
		if err != nil {
			return err
		}
		return w.sourcesLost(ctx, class)
	}, TwoCells, TwoHosts)

var sourceLostByCell = withLoss("source-lost-by-cell",
	"An offline move, as in source-lost, of a VM that its cell may move and recover by itself: its host is lost after the VM has stopped, and before the host let go. The VM starts in its next place by itself, inside the cell and in another cell.",
	func(ctx context.Context, w *world) error {
		class, err := w.delegated(ctx, "by-cell", smallVM)
		if err != nil {
			return err
		}
		return w.sourcesLost(ctx, class)
	}, TwoCells, TwoHosts, Delegation)

func (w *world) sourcesLost(ctx context.Context, class string) error {
	if err := w.offlineOnly(ctx); err != nil {
		return err
	}
	if err := w.sourceLost(ctx, "drained", class, w.cells[0]); err != nil {
		return fmt.Errorf("the host is drained, and the VM goes to another one of its cell:\n%w", err)
	}
	if err := w.sourceLost(ctx, "moved", class, w.cells[1]); err != nil {
		return fmt.Errorf("the VM goes to another cell:\n%w", err)
	}
	return nil
}

// sourceLost moves a new Machine of class from the first cell to the cell to, or drains its
// host if that is the same one, and loses the host once the VM has stopped for it.
func (w *world) sourceLost(ctx context.Context, name, class string, to *cell) error {
	c := w.cells[0]
	if err := w.volume(ctx, name); err != nil {
		return err
	}
	m := w.machine(name, w.cells[:1], withVolume(name), ofClass(class))
	if err := w.create(ctx, m); err != nil {
		return err
	}
	_, from, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	_, old, err := w.placesOf(ctx, c, m)
	if err != nil {
		return err
	}
	if old == nil {
		return w.unexpected("the cell has the VM of "+name, errors.New("it has none"), 0, w.in(c, "get machineinstances -o yaml"))
	}
	before, err := w.holdings(ctx)
	if err != nil {
		return err
	}

	// It cannot let go before it is lost.
	if err := from.LoseAnswers(ctx, "DeleteMachine", 1000); errors.Is(err, sim.ErrExternal) {
		leaveOut(ctx, "not checked: the loss of a host that a VM leaves, as the machine runtime is not simulated")
		return nil
	} else if err != nil {
		return err
	}
	w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, from) })
	w.atTheEnd(func(ctx context.Context) error { return from.LoseAnswers(ctx, "DeleteMachine", 0) })
	if to == c {
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, from, false) })
		err = w.setDrain(ctx, c, from, true)
	} else if err = w.allow(ctx, m, to); err == nil {
		err = w.migrate(ctx, m, computev1alpha1.MigrationModeOffline)
	}
	if err != nil {
		return err
	}
	look := []string{w.inCentral("get machine " + name + " -o yaml"), w.inCentral("get machineinstances,volumeattachments,networkattachments,fences -o yaml"),
		w.in(c, "get machineinstances,volumeattachments,networkattachments,fences -o yaml")}
	if err := w.await(ctx, "the VM has stopped, and its host "+from.Name()+" is told to let go of it", func() error {
		_, x, err := w.placesOf(ctx, c, m)
		if err != nil {
			return err
		}
		if x == nil || x.UID != old.UID {
			return errors.New("the instance " + old.Name + " is gone")
		}
		if x.DeletionTimestamp.IsZero() || running(x) {
			return errors.New(line(x))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	if err := from.Kill(ctx); err != nil {
		return err
	}
	if err := w.await(ctx, "the host "+from.Name()+" is Lost", func() error { return w.lost(ctx, c, from) }, w.in(c, "get host "+from.Name()+" -o yaml")); err != nil {
		return err
	}

	// Nobody helps, neither the host nor an operator.
	since := time.Now()
	var next *runtimev1alpha1.MachineInstance
	if err := w.await(ctx, fmt.Sprintf("the VM runs in %s, and not on the lost host %s, which stays away", to.Name(), from.Name()), func() error {
		_, x, err := w.placesOf(ctx, to, m)
		if err != nil {
			return err
		}
		if x == nil || x.UID == old.UID || !running(x) || !x.DeletionTimestamp.IsZero() || x.Spec.HostRef.Name == from.Name() {
			if err := w.central.Get(ctx, w.key(name), m); err != nil {
				return err
			}
			return errors.New(machineLine(m) + "; " + condition(m.Status.Conditions, computev1alpha1.ConditionMigration) + "; " + condition(m.Status.Conditions, computev1alpha1.ConditionRecovery))
		}
		next = x
		return nil
	}, look...); err != nil {
		return err
	}
	note(ctx, "%s: the VM ran again %.0f s after its host was declared lost", name, time.Since(since).Seconds())
	if err := w.cutOffAt(ctx, from, before); err != nil {
		return err
	}
	if err := w.await(ctx, "the Machine "+name+" runs, and its move is over", func() error {
		if err := w.central.Get(ctx, w.key(name), m); err != nil {
			return err
		}
		if m.Status.State != computev1alpha1.MachineStateRunning || computev1alpha1.MigrationActive(m.Status.Migration) {
			return errors.New(machineLine(m) + "; " + condition(m.Status.Conditions, computev1alpha1.ConditionMigration))
		}
		return nil
	}, look...); err != nil {
		return err
	}
	if err := w.lost(ctx, c, from); err != nil {
		return w.unexpected("the host "+from.Name()+" is still Lost", err, 0, w.in(c, "get host "+from.Name()+" -o yaml"))
	}

	if err := from.LoseAnswers(ctx, "DeleteMachine", 0); err != nil {
		return err
	}
	if err := w.returnHost(ctx, c, from); err != nil {
		return err
	}
	if err := w.await(ctx, "nothing of the VM is left on "+from.Name()+", which is back", func() error {
		return errors.Join(w.hostEmpty(ctx, c, from.Name()), w.gone(ctx, c, old.UID, old.Name))
	}, append(look, w.in(c, "get host,hostallocation "+from.Name()+" -o yaml"))...); err != nil {
		return err
	}
	if to != c {
		// The epoch went with it, in central too.
		if err := w.nothingOf(ctx, copyName(name, 1), w.cells...); err != nil {
			return err
		}
	}
	if _, x, err := w.placesOf(ctx, to, m); err != nil {
		return err
	} else if x == nil || x.UID != next.UID || !running(x) {
		return w.unexpected("the VM runs on where it was, as the lost host came back", errors.New(machineLine(m)), 0, look...)
	}
	if to == c {
		if err := w.undrain(ctx, c, from); err != nil {
			return err
		}
	}
	return w.remove(ctx, m)
}

// cutOffAt waits until the lost host can use nothing of what its plugins held before, and
// still hold: the backend let go of it, or blocks somebody since. In a cell the backend
// keeps a fenced attachment until its host is back.
func (w *world) cutOffAt(ctx context.Context, lost *sim.Host, before []sim.Holdings) error {
	var ids []string
	for _, h := range before {
		if strings.Contains(h.Part, "plugin of ") && strings.HasSuffix(h.Part, lost.Name()) {
			ids = append(ids, h.Attachments...)
		}
	}
	if len(ids) == 0 {
		leaveOut(ctx, "not checked: that the lost host is cut off, as nobody says what it holds (Fixture.Holdings)")
		return nil
	}
	return w.await(ctx, fmt.Sprintf("the backends let the lost host %s use nothing any more of what it still holds (%s)", lost.Name(), strings.Join(ids, ", ")), func() error {
		now, err := w.holdings(ctx)
		if err != nil {
			return err
		}
		var wrong []error
		for _, id := range ids {
			had, _ := holders(before, id)
			backends, plugins := holders(now, id)
			switch {
			case len(had) == 0 && w.fixture.Network == nil && w.fixture.Volume == nil:
				wrong = append(wrong, fmt.Errorf("no backend had %s", id))
			case len(had) == 0:
				leaveOut(ctx, "not checked: that the backend of %s let go of it, as it does not say so (Fixture.Holdings)", id)
			case slices.ContainsFunc(backends, func(b string) bool { return !blocksSince(before, now, b) }) || !slices.ContainsFunc(plugins, func(p string) bool { return strings.HasSuffix(p, lost.Name()) }):
				wrong = append(wrong, fmt.Errorf("%s is with %q", id, append(backends, plugins...)))
			}
		}
		return errors.Join(wrong...)
	})
}

// blocksSince reports whether the backend part blocks somebody now whom it did not before.
func blocksSince(before, now []sim.Holdings, part string) bool {
	blocks := func(all []sim.Holdings) []string {
		if i := slices.IndexFunc(all, func(h sim.Holdings) bool { return h.Part == part }); i >= 0 {
			return all[i].Blocks
		}
		return nil
	}
	return slices.ContainsFunc(blocks(now), func(b string) bool { return !slices.Contains(blocks(before), b) })
}
