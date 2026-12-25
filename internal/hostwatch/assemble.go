// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch

import (
	"fmt"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/celllifecycle"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/progress"
)

// Options are what Assemble runs the cell controller manager with.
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
	// DrainConcurrency is how many delegated Machines leave a drained host at once;
	// zero means lifecycle.DefaultDrainConcurrency.
	DrainConcurrency int
}

// Assemble adds to mgr, the cell controller manager's manager on the cell
// (cmd/ectobase-cell-controller-manager, and the suites that run it), the
// hostwatch (with the drain) and the lifecycle of delegated Machines
// (package celllifecycle), each wrapped by a progress Tracker, central's
// marks on the grants that no provider serves, for those of the cell's executions,
// the renewer of the progress Lease policy.LeaseControllerManagerProgress in
// runtimev1alpha1.DefaultElectionNamespace, and the readiness checks
// "cell-configuration" and "progress" (cell-controllers spec §4, §5.1).
// The manager's cache must hold Leases of LeaseNamespace and of the
// election namespace.
func Assemble(mgr ctrl.Manager, o Options) error {
	cellConfig := cellconfig.NewReader(mgr.GetClient())
	if err := mgr.AddReadyzCheck("cell-configuration", cellConfig.Check); err != nil {
		return err
	}
	renewer := &progress.Renewer{
		Namespace: runtimev1alpha1.DefaultElectionNamespace,
		Name:      policy.LeaseControllerManagerProgress,
		Bound:     o.StallBound,
		Holder:    o.Holder,
	}
	if err := progress.Add(mgr, renewer); err != nil {
		return fmt.Errorf("adding the progress Lease: %w", err)
	}
	watch := &Reconciler{
		Client:         mgr.GetClient(),
		APIReader:      o.APIReader,
		LeaseNamespace: o.LeaseNamespace,
		Config:         cellConfig.Get,
		Tracker:        renewer.Tracker,
	}
	if err := watch.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the hostwatch: %w", err)
	}
	if err := (&celllifecycle.Reconciler{Client: mgr.GetClient(), APIReader: o.APIReader, Tracker: renewer.Tracker,
		Brake: watch.Brake, DrainConcurrency: o.DrainConcurrency}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the lifecycle of delegated Machines: %w", err)
	}
	if err := (&scheduler.ProviderReconciler{
		Client: mgr.GetClient(), LeaseNamespace: runtimev1alpha1.DefaultElectionNamespace, Executions: true}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the watch of the network providers: %w", err)
	}
	if err := (&scheduler.VolumeProviderReconciler{ProviderReconciler: scheduler.ProviderReconciler{
		Client: mgr.GetClient(), LeaseNamespace: runtimev1alpha1.DefaultElectionNamespace, Executions: true}}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the watch of the volume providers: %w", err)
	}
	return nil
}

// tracked is one of r's controllers, its every Reconcile recorded in r.Tracker if
// set, by the wall clock the progress renewer reads too.
func (r *Reconciler) tracked(c reconcile.Reconciler) reconcile.Reconciler {
	if r.Tracker == nil {
		return c
	}
	return progress.Wrap(c, r.Tracker, time.Now)
}
