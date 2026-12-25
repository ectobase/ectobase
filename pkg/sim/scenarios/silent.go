//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

var silentConnection = scenario("silent-connection",
	"The connections of a host to its cell go dead without being closed, and later those of the cell to central. Neither is declared lost, and the VM runs on at its epoch: a Lease and its grace period last longer than a client needs to give a dead connection up. The Lease alone may run out meanwhile.",
	func(ctx context.Context, w *world) error {
		m := w.machine("steady", w.cells[:1])
		if err := w.create(ctx, m); err != nil {
			return err
		}
		c, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		runsOn, err := w.watchRunning(ctx, c, copyName(m.Name, 1))
		if err != nil {
			return err
		}
		if err := w.outlasts(ctx, "host "+h.Name(), h.Stall, c.api,
			client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.Name()}, runtimev1alpha1.AnnotationLost); err != nil {
			return err
		}
		if err := w.outlasts(ctx, "cell "+c.Name(), c.Stall, w.central,
			client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(c.Name())}, computev1alpha1.AnnotationCellLost); err != nil {
			return err
		}
		if err := w.runs(ctx, m, 1); err != nil {
			return err
		}
		return runsOn()
	}, DefaultTimings)

// outlasts stalls the connections with which who renews its Lease, and waits until it is
// renewed again. lost is the annotation of a Lease whose holder is lost.
func (w *world) outlasts(ctx context.Context, who string, stall func(context.Context) error, api client.Client, key client.ObjectKey, lost string) error {
	l := &coordinationv1.Lease{}
	if err := api.Get(ctx, key, l); err != nil {
		return err
	}
	if l.Annotations[lost] != "" || l.Spec.RenewTime == nil {
		return fmt.Errorf("the %s does not renew its Lease %s, or is lost already", who, key)
	}
	last := l.Spec.RenewTime.Time
	if err := stall(ctx); err != nil {
		return err
	}
	stalled := time.Now()
	var declared error
	if err := w.await(ctx, "the "+who+", whose connections went silent, renews its Lease again", func() error {
		if err := api.Get(ctx, key, l); err != nil {
			return err
		}
		if l.Annotations[lost] != "" {
			declared = fmt.Errorf("it was declared lost %.1f s after its last renewal", time.Since(last).Seconds())
			return nil
		}
		if l.Spec.RenewTime == nil {
			return errors.New("its Lease shows no renewal")
		}
		if !l.Spec.RenewTime.After(stalled) {
			last = l.Spec.RenewTime.Time
			return fmt.Errorf("the last renewal is %.1f s ago", time.Since(last).Seconds())
		}
		return nil
	}, "the Lease "+key.String()); err != nil {
		return err
	}
	if declared != nil {
		return w.unexpected("the "+who+", whose connections went silent, is not lost", declared, time.Since(stalled), "the Lease "+key.String())
	}
	if l.Spec.LeaseDurationSeconds == nil {
		return errors.New("the Lease " + key.String() + " has no duration")
	}
	note(ctx, "the %s renewed nothing for %.1f s; its Lease lasts %d s", who, l.Spec.RenewTime.Sub(last).Seconds(), *l.Spec.LeaseDurationSeconds)
	return nil
}
