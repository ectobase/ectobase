//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Central gives a cell a range of epochs for a Machine. The Machine stays at the epoch below
// the range, that of its assignment, and each run of the VM is an execution at the next epoch
// of the range. The execution, its grants and the Fence of its host's loss are in the cell
// only. A move by central, or the loss of the cell, gives the Machine a new range.
//
// A scenario counts the runs of a VM from 1, and what is here finds them.

// epochRange is what a scenario knows of the present range of a Machine.
type epochRange struct {
	epoch  int64 // of the assignment
	before int64 // the runs that the VM had before this range
}

// class makes a MachineClass for this scenario and returns its name.
func (w *world) class(ctx context.Context, name string, resources corev1.ResourceList) (string, error) {
	c := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: w.ns + "-" + name},
		Spec: computev1alpha1.MachineClassSpec{Resources: resources, Recovery: &computev1alpha1.MachineClassRecovery{Delegated: true}}}
	if err := w.central.Create(ctx, c); err != nil {
		return "", err
	}
	w.classes = append(w.classes, c)
	return c.Name, nil
}

func (w *world) rangeOf(m *computev1alpha1.Machine) epochRange {
	if r, ok := w.ranges[m.Name]; ok {
		return r
	}
	return epochRange{epoch: 1}
}

// afterRange is the epoch of the assignment that follows the present one. held: the epoch
// between them only held a place, as for a planned move by central.
func (w *world) afterRange(m *computev1alpha1.Machine, held bool) int64 {
	next := w.rangeOf(m).epoch + runtimev1alpha1.DelegatedEpochs + 1
	if held {
		next++
	}
	return next
}

// newRange: central gives m a new range from its n-th run on.
func (w *world) newRange(m *computev1alpha1.Machine, n int64, held bool) {
	w.ranges[m.Name] = epochRange{epoch: w.afterRange(m, held), before: n - 1}
}

// nth is the epoch of the n-th run of m.
func (w *world) nth(m *computev1alpha1.Machine, n int64) int64 {
	r := w.rangeOf(m)
	return r.epoch + n - r.before
}

// count is how many runs m had, by what central said of it last.
func (w *world) count(m *computev1alpha1.Machine) int64 {
	r := w.rangeOf(m)
	return m.Status.ExecutionEpoch - r.epoch + r.before
}

// run is the name of the execution of m's n-th run.
func (w *world) run(m *computev1alpha1.Machine, n int64) string { return copyName(m.Name, w.nth(m, n)) }

// isAt waits until m is in state at its n-th run, and reads it into m. Central and the cell
// have to say the same.
func (w *world) isAt(ctx context.Context, m *computev1alpha1.Machine, state computev1alpha1.MachineState, n int64) error {
	epoch, runs := w.rangeOf(m).epoch, w.nth(m, n)
	return w.await(ctx, fmt.Sprintf("the Machine %s is %s at epoch %d, and its cell runs it at epoch %d", m.Name, state, epoch, runs), func() error {
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		if s := m.Status; s.State != state || s.Epoch != epoch || s.ExecutionEpoch != runs || s.Host == "" {
			return fmt.Errorf("%s; its cell runs it at epoch %d", machineLine(m), s.ExecutionEpoch)
		}
		c, _, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		x, err := w.execution(ctx, c, m)
		if err != nil {
			return err
		}
		if x.Spec.Epoch != runs || string(x.Status.State) != string(state) || x.Status.Host != m.Status.Host {
			return fmt.Errorf("%s; in %s: %s", machineLine(m), c.Name(), line(x))
		}
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"), w.inCentral("get machineinstances,fences"), w.inCells("get machineinstances,volumeattachments,networkattachments,fences"))
}

// runsAt is isAt for a VM that runs.
func (w *world) runsAt(ctx context.Context, m *computev1alpha1.Machine, n int64) error {
	return w.isAt(ctx, m, computev1alpha1.MachineStateRunning, n)
}

// inCells is a command for each cell, for whoever looks into a failure.
func (w *world) inCells(args string) string {
	all := ""
	for i, c := range w.cells {
		if i > 0 {
			all += "; "
		}
		all += w.in(c, args)
	}
	return all
}

// executionOf is the cell that runs m, and the name of the present execution, with which
// those of its grants begin.
func (w *world) executionOf(ctx context.Context, m *computev1alpha1.Machine) (*cell, string, error) {
	c, _, err := w.cellOf(ctx, m)
	if err != nil {
		return nil, "", err
	}
	x, err := w.execution(ctx, c, m)
	if err != nil {
		return nil, "", err
	}
	return c, x.Name, nil
}

// holder is the last run that a scenario saw hold a Volume, and the volume's epoch then.
type holder struct{ nth, epoch int64 }

// heldAt is an error unless epoch is one at which the n-th run to have the Volume holds it.
// Only the order is known: a range has more epochs than runs, and a later run has a higher
// one.
func (w *world) heldAt(volume string, n, epoch int64) error {
	last := w.holders[volume]
	if n < last.nth || (n == last.nth) != (epoch == last.epoch) || epoch < last.epoch {
		return fmt.Errorf("the grant is of the volume's epoch %d, and that of run %d to have it was of %d", epoch, last.nth, last.epoch)
	}
	w.holders[volume] = holder{n, epoch}
	return nil
}

// lossOfRun is the end of a run by a loss: who fences it, and what follows.
type lossOfRun struct {
	// in is the cell that fences it, nil for central.
	in          *cell
	fence, next string
	reason      runtimev1alpha1.FenceReason
}

// hostLost is the end of m's first run by the loss of its host: its cell c fences the
// execution, and makes the next one.
func (w *world) hostLost(c *cell, m *computev1alpha1.Machine) lossOfRun {
	return lossOfRun{in: c, fence: w.run(m, 1), next: w.run(m, 2), reason: runtimev1alpha1.FenceReasonHostLost}
}

// cellLost is the end of m's first range by the loss of its cell: central fences all of the
// range, and makes the next assignment.
func (w *world) cellLost(m *computev1alpha1.Machine) lossOfRun {
	return lossOfRun{fence: copyName(m.Name, 1), next: copyName(m.Name, w.afterRange(m, false)), reason: runtimev1alpha1.FenceReasonCellLost}
}

// fencedIn is where the Fence of l is, and look makes a command for whoever looks into it.
func (w *world) fencedIn(l lossOfRun) (where string, api client.Client, look func(string) string) {
	if l.in == nil {
		return "central", w.central, w.inCentral
	}
	return l.in.Name(), l.in.api, func(args string) string { return w.in(l.in, args) }
}

// add creates m, and those of its Volumes that the scenario has not made.
func (w *world) add(ctx context.Context, m *computev1alpha1.Machine) error {
	for _, v := range m.Spec.Volumes {
		if v.VolumeRef != nil {
			if err := client.IgnoreAlreadyExists(w.volume(ctx, v.VolumeRef.Name)); err != nil {
				return err
			}
		}
	}
	return w.central.Create(ctx, m)
}
