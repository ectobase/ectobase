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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// moments is how many Machines the scenario deletes in each phase.
const moments = 12

var deletion = scenario("deletion",
	"Machines are deleted at many moments: while they are created, powered off, or moved offline or live. Each goes with everything it had, its volume too, and a new one of the same name starts.",
	func(ctx context.Context, w *world) error {
		hosts := 0
		for _, c := range w.cells {
			hosts += len(c.Hosts())
		}
		live := strings.ToLower(string(computev1alpha1.MigrationModeLive))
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
		return w.deleteAll(ctx)
	})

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
