// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

// Process is a cell process a spec runs in this test process: a broker
// (RunBroker), a cell scheduler (RunCellScheduler) or a cell controller
// manager (RunCellControllerManager), each a manager of its own.
type Process struct {
	probes string
	cancel context.CancelFunc
	done   chan struct{}
	err    error
	once   sync.Once
}

// runProcess runs start, the process's manager whose probes answer at
// probes, until the process is stopped.
func runProcess(start func(context.Context) error, probes string) *Process {
	ctx, cancel := context.WithCancel(context.Background())
	p := &Process{probes: probes, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		p.err = start(ctx)
	}()
	return p
}

// Ready returns the HTTP status of the process's readiness check named
// check (its manager's /readyz/<check>), 0 if it cannot be reached.
func (p *Process) Ready(check string) int { return ReadyStatus(p.probes, check) }

// Stop stops the process and waits until it has.
func (p *Process) Stop() {
	p.once.Do(func() {
		p.cancel()
		<-p.done
	})
}

// Exited is closed once the process stopped, by Stop or by itself.
func (p *Process) Exited() <-chan struct{} { return p.done }

// Err is why the process stopped: nil after Stop, the manager's error if it
// stopped by itself. Read it once Exited is closed.
func (p *Process) Err() error {
	<-p.done
	return p.err
}

// CellProcessOptions adjust a cell scheduler or cell controller manager a
// spec runs.
type CellProcessOptions struct {
	// LeaseNamespace holds the hosts' Leases; empty means
	// runtimev1alpha1.DefaultHostLeaseNamespace.
	LeaseNamespace string
	// Election overrides the leader-election timings (LeaseDuration,
	// RenewDeadline, RetryPeriod); zero means the binaries'.
	LeaseDuration, RenewDeadline, RetryPeriod time.Duration
	// KeepLeadOnStop keeps the election Lease when the process stops, as a
	// process that dies does: a successor waits for it to expire.
	KeepLeadOnStop bool
	// Config overrides the process's identity (the cell's certificate for
	// it, if nil).
	Config *rest.Config
}

// RunCellScheduler runs what cmd/ectobase-cell-scheduler runs
// (hostscheduler.Assemble, cellprocess.ManagerOptions: elected, its progress
// Lease, its readiness checks) against cellEnv with the cell scheduler's
// certificate, until it is stopped.
func RunCellScheduler(cellEnv *Cell, scheme *runtime.Scheme, o CellProcessOptions) *Process {
	if o.Config == nil {
		o.Config = cellEnv.SchedulerConfig()
	}
	return runCellProcess(scheme, o, policy.LeaseScheduler, func(mgr manager.Manager, f *cellprocess.Flags, identity string) error {
		return hostscheduler.Assemble(mgr, hostscheduler.Options{LeaseNamespace: f.LeaseNamespace, StallBound: f.ProgressStallBound, Holder: identity})
	})
}

// RunCellControllerManager runs what cmd/ectobase-cell-controller-manager
// runs (hostwatch.Assemble, cellprocess.ManagerOptions) against cellEnv
// with the cell controller manager's certificate, until it is stopped.
func RunCellControllerManager(cellEnv *Cell, scheme *runtime.Scheme, o CellProcessOptions) *Process {
	if o.Config == nil {
		o.Config = cellEnv.ControllerManagerConfig()
	}
	return runCellProcess(scheme, o, policy.LeaseControllerManager, func(mgr manager.Manager, f *cellprocess.Flags, identity string) error {
		return hostwatch.Assemble(mgr, hostwatch.Options{LeaseNamespace: f.LeaseNamespace, StallBound: f.ProgressStallBound, Holder: identity})
	})
}

func runCellProcess(scheme *runtime.Scheme, o CellProcessOptions, electionID string, assemble func(manager.Manager, *cellprocess.Flags, string) error) *Process {
	if o.LeaseNamespace == "" {
		o.LeaseNamespace = runtimev1alpha1.DefaultHostLeaseNamespace
	}
	probes := ProbeAddress()
	f := &cellprocess.Flags{
		LeaseNamespace:          o.LeaseNamespace,
		LeaderElectionNamespace: runtimev1alpha1.DefaultElectionNamespace,
		ProgressStallBound:      2 * time.Minute,
		MetricsAddr:             "0",
		ProbeAddr:               probes,
	}
	opts, tenure, err := cellprocess.ManagerOptions(f, o.Config, scheme, electionID)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	// Processes of one kind run one after another, or side by side, in this
	// test process: controller names are otherwise unique per process.
	opts.Controller = config.Controller{SkipNameValidation: ptr.To(true)}
	opts.LeaderElectionReleaseOnCancel = !o.KeepLeadOnStop
	if o.LeaseDuration > 0 {
		opts.LeaseDuration, opts.RenewDeadline, opts.RetryPeriod = ptr.To(o.LeaseDuration), ptr.To(o.RenewDeadline), ptr.To(o.RetryPeriod)
	}
	mgr, err := ctrl.NewManager(o.Config, opts)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(assemble(mgr, f, tenure.Identity())).To(gomega.Succeed())
	return runProcess(func(ctx context.Context) error { return cellprocess.StartManager(ctx, mgr, tenure) }, probes)
}

// StartCellControllers runs a cell scheduler and a cell controller manager
// against cellEnv (RunCellScheduler, RunCellControllerManager) until the
// returned func is called; either stopping by itself fails the spec.
func StartCellControllers(cellEnv *Cell, scheme *runtime.Scheme) (stop func()) {
	procs := []*Process{
		RunCellScheduler(cellEnv, scheme, CellProcessOptions{}),
		RunCellControllerManager(cellEnv, scheme, CellProcessOptions{}),
	}
	for _, p := range procs {
		go func() {
			defer ginkgo.GinkgoRecover()
			<-p.Exited()
			gomega.Expect(p.Err()).To(gomega.Succeed(), "a cell process stopped by itself")
		}()
	}
	return func() {
		for _, p := range procs {
			p.Stop()
		}
	}
}
