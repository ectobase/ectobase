// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellauthority"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/progress"
)

// Options are what Assemble runs the cell scheduler with.
type Options struct {
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// StallBound is how long one reconcile may be in flight before the
	// progress Lease stops being renewed; zero means
	// progress.DefaultStallBound.
	StallBound time.Duration
	// APIReader reads past the cache; nil means the manager's (a test
	// seam).
	APIReader client.Reader
	// Holder is the progress Lease's holder: the process's election
	// identity (the lock's), which the broker requires of it; empty means
	// the hostname.
	Holder string
	// SweepPeriod is the time between the allocation sweep's snapshots;
	// zero means DefaultSweepPeriod.
	SweepPeriod time.Duration
	// SweepGate, when set, holds each sweep until it receives (a test
	// seam: placement waits for the first).
	SweepGate <-chan struct{}
	// AfterWrite, when set, is called after each reservation and each
	// binding the cell answered 2xx, with StepReserve or StepBind: the
	// cellfaults build's crash hook (a test seam; nil in production).
	AfterWrite func(step string)
	// MaxClockSkew is the clock skew assumed between the scheduler and the
	// broker, by which the cell's execution authority counts as expired
	// early; zero means cellauthority.DefaultMaxClockSkew.
	MaxClockSkew time.Duration
}

// Assemble adds to mgr, the cell scheduler's manager on the cell
// (cmd/ectobase-cell-scheduler, and the suites that run it), the host
// scheduler (with the binding controller) wrapped by a progress Tracker,
// the renewer of the progress Lease policy.LeaseSchedulerProgress in
// runtimev1alpha1.DefaultElectionNamespace, and the readiness checks
// "cell-configuration" and "progress" (cell-controllers spec §4, §5.1).
// The manager's cache must hold Leases of LeaseNamespace and of the
// election namespace.
func Assemble(mgr ctrl.Manager, o Options) error {
	cellConfig := cellconfig.NewReader(mgr.GetClient())
	if err := mgr.AddReadyzCheck("cell-configuration", cellConfig.Check); err != nil {
		return err
	}
	reader := o.APIReader
	if reader == nil {
		reader = mgr.GetAPIReader()
	}
	// The allocation sweep (design §4.11, §4.17): placement waits for
	// its first classification, and so does the progress Lease, so the
	// cell does not report scheduling ready before it.
	sweep := &Sweep{Reader: reader, Client: mgr.GetClient(), Period: o.SweepPeriod, Gate: o.SweepGate}
	if err := mgr.Add(sweep); err != nil {
		return fmt.Errorf("adding the allocation sweep: %w", err)
	}
	renewer := &progress.Renewer{
		Namespace: runtimev1alpha1.DefaultElectionNamespace,
		Name:      policy.LeaseSchedulerProgress,
		Bound:     o.StallBound,
		Holder:    o.Holder,
		Ready:     sweep.Classified,
	}
	if err := progress.Add(mgr, renewer); err != nil {
		return fmt.Errorf("adding the progress Lease: %w", err)
	}
	records := &RecordLocks{}
	if err := (&Reconciler{
		Client:         mgr.GetClient(),
		APIReader:      o.APIReader,
		LeaseNamespace: o.LeaseNamespace,
		Config:         cellConfig.Get,
		Tracker:        renewer.Tracker,
		Classified:     sweep.Classified,
		Records:        records,
		AfterWrite:     o.AfterWrite,
		Authority:      cellauthority.Gate{Reader: reader, MaxClockSkew: o.MaxClockSkew},
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the host scheduler: %w", err)
	}
	if err := (&AllocationReconciler{
		Client:         mgr.GetClient(),
		APIReader:      o.APIReader,
		LeaseNamespace: o.LeaseNamespace,
		Config:         cellConfig.Get,
		Tracker:        renewer.Tracker,
		Records:        records,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the allocation records: %w", err)
	}
	return nil
}

// tracked is r, its every Reconcile recorded in r.Tracker if set, by the
// wall clock the progress renewer reads too.
func (r *Reconciler) tracked() reconcile.Reconciler {
	if r.Tracker == nil {
		return r
	}
	return progress.Wrap(r, r.Tracker, time.Now)
}
