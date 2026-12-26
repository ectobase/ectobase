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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// moments is how many Machines the scenario deletes in each phase.
const moments = 12

var deletion = scenario("deletion",
	"Machines are deleted at many moments: while they are created, powered off, or moved offline or live. Each goes with everything it had, its volume too, and a new one of the same name starts. So does one whose live move gets stuck, inside its cell or between two: the old host sends the VM and never gets done, or the new one has it and nobody hears that it runs there.",
	func(ctx context.Context, w *world) error {
		hosts := 0
		for _, c := range w.cells {
			hosts += len(c.Hosts())
		}
		live, mayGoLive := strings.ToLower(string(computev1alpha1.MigrationModeLive)), true
		migrates := func(mode computev1alpha1.MigrationMode) phase {
			return phase{name: strings.ToLower(string(mode)),
				begins: func(ctx context.Context, m *computev1alpha1.Machine) error { return w.migrate(ctx, m, mode) },
				ends: func(ctx context.Context, m *computev1alpha1.Machine) error {
					return w.moved(ctx, m, w.afterRange(m, true), mode, "")
				}}
		}
		for _, k := range []phase{
			{name: "created",
				ends: func(ctx context.Context, m *computev1alpha1.Machine) error { return w.runsAt(ctx, m, 1) }},
			{name: "off",
				begins: func(ctx context.Context, m *computev1alpha1.Machine) error {
					return w.power(ctx, m, computev1alpha1.PowerOff)
				},
				ends: func(ctx context.Context, m *computev1alpha1.Machine) error {
					return w.isAt(ctx, m, computev1alpha1.MachineStateStopped, 1)
				}},
			migrates(computev1alpha1.MigrationModeOffline),
			migrates(computev1alpha1.MigrationModeLive),
		} {
			// The Machines before it have shown what the network can.
			if k.name == live {
				err := w.liveNetwork(ctx)
				var u *unmet
				if errors.As(err, &u) {
					leaveOut(ctx, "Machines that are deleted while they move live: %s", u)
					mayGoLive = false
					continue
				}
				if err != nil {
					return err
				}
			}
			// One Machine goes through all of it, and shows how long that takes here and
			// now. The others are deleted at moments all over that time, and a little later.
			since := time.Now()
			whole, err := w.enter(ctx, k, k.name)
			if err != nil {
				return err
			}
			if k.begins != nil {
				since = time.Now()
				if err := k.begins(ctx, whole); err != nil {
					return err
				}
			}
			if err := k.ends(ctx, whole); err != nil {
				return err
			}
			step := time.Since(since) * 5 / 4 / moments
			if err := w.deleteWithVolume(ctx, whole); err != nil {
				return err
			}
			// In groups of one for each host, as they need room beside those that are
			// still going.
			for first := 0; first < moments; first += hosts {
				last := min(first+hosts, moments)
				errs := make(chan error)
				for i := first; i < last; i++ {
					go func() { errs <- w.deleteAfter(ctx, k, i, step) }()
				}
				var all []error
				for i := first; i < last; i++ {
					all = append(all, <-errs)
				}
				if err := errors.Join(all...); err != nil {
					return err
				}
			}
			if err := w.again(ctx, k.name); err != nil {
				return err
			}
		}
		if err := w.deleteAll(ctx); err != nil || !mayGoLive {
			return err
		}
		return w.deletedWhenStuck(ctx)
	})

// deletedWhenStuck deletes Machines whose live move does not get on, and only then lets the
// hosts work again: nobody may wait for them.
func (w *world) deletedWhenStuck(ctx context.Context) error {
	for _, to := range w.cells[:min(2, len(w.cells))] {
		where := "inside"
		if to != w.cells[0] {
			where = "between"
		} else if len(to.Hosts()) < 2 {
			leaveOut(ctx, "not checked: the deletion of a Machine whose live move inside a cell gets stuck, as a cell has one host")
			continue
		}
		for _, sending := range []bool{true, false} {
			name, stuck := where+"-arrived", "the new host has the VM, and does not hear that it runs"
			if sending {
				name, stuck = where+"-sending", "the old host sends the VM, and never gets done"
			}
			if err := w.deletedStuck(ctx, name, to, sending); errors.Is(err, sim.ErrExternal) {
				leaveOut(ctx, "not checked: the deletion of a Machine whose live move gets stuck, as the machine runtime is not simulated")
				return nil
			} else if err != nil {
				return fmt.Errorf("the Machine %s moves live from %s to %s, %s, and it is deleted:\n%w", name, w.cells[0].Name(), to.Name(), stuck, err)
			}
		}
	}
	if len(w.cells) < 2 {
		leaveOut(ctx, "not checked: the deletion of a Machine whose live move to another cell gets stuck, as there is one cell")
	}
	return nil
}

// deletedStuck moves a new Machine live from the first cell to the cell to, which may be the
// same one, and deletes it with its Volume. sending: its host never gets done with sending
// the VM. Else the host that it came to promotes it, and every answer to that is lost.
func (w *world) deletedStuck(ctx context.Context, name string, to *cell, sending bool) error {
	c := w.cells[0]
	stuck := func(ctx context.Context, on bool) error {
		var errs []error
		for _, h := range c.Hosts() {
			if sending && on {
				errs = append(errs, h.Transfers(ctx, sim.TransfersGoOn))
			} else if sending {
				errs = append(errs, h.Transfers(ctx, sim.TransfersEnd))
			}
		}
		for _, h := range to.Hosts() {
			if !sending && on {
				errs = append(errs, h.LoseAnswers(ctx, "Promote", 1000))
			} else if !sending {
				errs = append(errs, h.LoseAnswers(ctx, "Promote", 0))
			}
		}
		return errors.Join(errs...)
	}
	if err := stuck(ctx, true); err != nil {
		return err
	}
	w.atTheEnd(func(ctx context.Context) error { return stuck(ctx, false) })
	if err := w.volume(ctx, name); err != nil {
		return err
	}
	m := w.machine(name, w.cells[:1], withVolume(name))
	if err := w.create(ctx, m); err != nil {
		return err
	}
	_, from, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	next := w.run(m, 2)
	if to != c {
		next = copyName(m.Name, w.afterRange(m, true)+1)
	}
	if err := w.leaves(ctx, m, from, to); err != nil {
		return err
	}
	if sending {
		err = w.copyIn(ctx, c, w.run(m, 1), "is being sent to another host", func(x *runtimev1alpha1.MachineInstance) bool {
			return x.Status.Migration != nil && x.Status.Migration.Phase == runtimev1alpha1.InstanceMigrationRunning
		})
	} else {
		err = w.copyIn(ctx, to, next, "is the VM from now on, and its host did not say that it is promoted", func(x *runtimev1alpha1.MachineInstance) bool {
			return x.Spec.Role == runtimev1alpha1.RoleExecution && !meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionPromoted)
		})
	}
	if err != nil {
		return err
	}
	if err := w.deleteWithVolume(ctx, m); err != nil {
		return err
	}
	if err := w.nothingLeft(ctx); err != nil {
		return err
	}
	if err := stuck(ctx, false); err != nil || to != c {
		return err
	}
	return w.undrain(ctx, c, from)
}

// phase is what happens to a Machine when it is deleted.
type phase struct {
	name string
	// begins starts it for a Machine that runs. Without it, it is the creation.
	begins func(context.Context, *computev1alpha1.Machine) error
	// ends waits until it is over.
	ends func(context.Context, *computev1alpha1.Machine) error
}

// enter makes a Machine with a Volume of its name, which runs already if k needs that.
func (w *world) enter(ctx context.Context, k phase, name string) (*computev1alpha1.Machine, error) {
	if err := w.volume(ctx, name); err != nil {
		return nil, err
	}
	m := w.machine(name, w.cells, withVolume(name))
	if k.begins == nil {
		return m, w.add(ctx, m)
	}
	return m, w.create(ctx, m)
}

// deleteAfter deletes a new Machine i steps after k began for it.
func (w *world) deleteAfter(ctx context.Context, k phase, i int, step time.Duration) error {
	m, err := w.enter(ctx, k, fmt.Sprintf("%s-%d", k.name, i))
	if err != nil {
		return err
	}
	if k.begins != nil {
		if err := k.begins(ctx, m); err != nil {
			return err
		}
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(time.Duration(i) * step):
	}
	return w.deleteWithVolume(ctx, m)
}

// deleteWithVolume deletes m and the Volume of its name at once. Central refuses to
// delete an object that gets a finalizer in the same moment, and the caller repeats it.
func (w *world) deleteWithVolume(ctx context.Context, m *computev1alpha1.Machine) error {
	meta := metav1.ObjectMeta{Namespace: m.Namespace, Name: m.Name}
	for _, o := range []client.Object{&computev1alpha1.Machine{ObjectMeta: meta}, &storagev1alpha1.Volume{ObjectMeta: meta}} {
		if err := retry.RetryOnConflict(retry.DefaultBackoff, func() error { return w.central.Delete(ctx, o) }); err != nil {
			return err
		}
	}
	return nil
}

// again makes the deleted Machine name and its Volume anew, as soon as the names are
// free: nothing of the old one is in the way.
func (w *world) again(ctx context.Context, name string) error {
	old := []client.Object{&computev1alpha1.Machine{}, &storagev1alpha1.Volume{}}
	if err := w.await(ctx, "the deleted Machine "+name+" and its Volume are gone", func() error {
		return errors.Join(isGone(ctx, w.central, w.key(name), old[0]), isGone(ctx, w.central, w.key(name), old[1]))
	}, w.inCentral("get machine,volume "+name+" -o yaml")); err != nil {
		return err
	}
	if err := w.volume(ctx, name); err != nil {
		return err
	}
	if err := w.create(ctx, w.machine(name, w.cells, withVolume(name))); err != nil {
		return fmt.Errorf("a new Machine with the name of a deleted one:\n%w", err)
	}
	return nil
}
