// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/clientrate"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

// Process is a cell process a spec runs in this test process: a broker
// (RunBroker), a cell scheduler (RunCellScheduler) or a cell controller
// manager (RunCellControllerManager), each a manager of its own.
type Process struct {
	probes string
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	err    error
	// byItself: it ended before anything stopped it.
	byItself bool
	once     sync.Once

	// dead: the process was killed (Kill, CrashAfter); no request of its
	// leaves it any more.
	dead atomic.Bool
	mu   sync.Mutex
	// paused, while set (Pause), holds the process's requests until it is
	// closed (Resume).
	paused chan struct{}
}

// newProcess is a process not started yet (run).
func newProcess(probes string) *Process {
	ctx, cancel := context.WithCancel(context.Background())
	return &Process{probes: probes, ctx: ctx, cancel: cancel, done: make(chan struct{})}
}

// runProcess runs start, the process's manager whose probes answer at
// probes, until the process is stopped.
func runProcess(start func(context.Context) error, probes string) *Process {
	p := newProcess(probes)
	p.run(start)
	return p
}

// run runs start until p is stopped.
func (p *Process) run(start func(context.Context) error) {
	go func() {
		defer close(p.done)
		p.err = start(p.ctx)
		p.byItself = p.ctx.Err() == nil
	}()
}

// ErrKilled is the error of every request of a killed process.
var ErrKilled = errors.New("testenv: the process was killed")

// wrap is the transport of every client of p (its election lock's
// included): it refuses every request once p is killed, and holds each
// while p is paused.
func (p *Process) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		p.mu.Lock()
		paused := p.paused
		p.mu.Unlock()
		if paused != nil {
			select {
			case <-paused:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		if p.dead.Load() {
			return nil, ErrKilled
		}
		return rt.RoundTrip(r)
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Ready returns the HTTP status of the process's readiness check named
// check (its manager's /readyz/<check>), 0 if it cannot be reached.
func (p *Process) Ready(check string) int { return ReadyStatus(p.probes, check) }

// Stop stops the process and waits until it has; a paused process is
// resumed first.
func (p *Process) Stop() {
	p.Resume()
	p.once.Do(p.cancel)
	<-p.done
}

// Kill stops the process as a crash does: from now on no request of its
// leaves it (its election Lease is not released, and a write in flight
// is answered to nobody), and it stops; Kill returns once it has.
func (p *Process) Kill() {
	p.crash()
	<-p.done
}

// Killed reports whether the process was killed (Kill, CrashAfter).
func (p *Process) Killed() bool { return p.dead.Load() }

// crash is Kill without the wait: a write's answer calls it from inside
// the process.
func (p *Process) crash() {
	p.dead.Store(true)
	p.Resume()
	p.once.Do(p.cancel)
}

// Pause holds every request of the process from now on, as a process
// stopped (SIGSTOP) or cut off from the cell would, until Resume or Kill;
// a request whose caller gives up meanwhile is not sent.
func (p *Process) Pause() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.paused == nil {
		p.paused = make(chan struct{})
	}
}

// Resume sends the requests Pause held, and lets the next ones through.
func (p *Process) Resume() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.paused != nil {
		close(p.paused)
		p.paused = nil
	}
}

// Supervise waits for the end of the process and returns why it failed: it
// ended though nothing stopped or killed it, with an error or without one, or
// it ended with an error when it was stopped (Stop).
func (p *Process) Supervise() error {
	<-p.done
	switch {
	case p.byItself && p.err == nil:
		return errors.New("it ended by itself, without an error")
	case p.byItself:
		return fmt.Errorf("it ended by itself: %w", p.err)
	case p.Killed():
		return nil
	}
	return p.err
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
	// CrashAfter, for a cell scheduler, kills it (Kill) right after a
	// write of this step was answered 2xx: hostscheduler.StepReserve or
	// StepBind. It is the scheduler crash hook of the cell allocation and
	// fencing design (§7, Mechanisms) in this test process; the binary's
	// is cellfaults.EnvSchedulerExitAfter.
	CrashAfter string
}

// RunCellScheduler runs what cmd/ectobase-cell-scheduler runs
// (hostscheduler.Assemble, cellprocess.ManagerOptions: elected, its progress
// Lease, its readiness checks) against cellEnv with the cell scheduler's
// certificate, until it is stopped.
func RunCellScheduler(cellEnv *Cell, scheme *runtime.Scheme, o CellProcessOptions) *Process {
	if o.Config == nil {
		o.Config = cellEnv.SchedulerConfig()
	}
	return runCellProcess(scheme, o, policy.LeaseScheduler, func(p *Process, mgr manager.Manager, f *cellprocess.Flags, identity string) error {
		hso := hostscheduler.Options{LeaseNamespace: f.LeaseNamespace, StallBound: f.ProgressStallBound, Holder: identity}
		if o.CrashAfter != "" {
			hso.AfterWrite = func(step string) {
				if step == o.CrashAfter {
					p.crash()
				}
			}
		}
		return hostscheduler.Assemble(mgr, hso)
	})
}

// RunCellControllerManager runs what cmd/ectobase-cell-controller-manager
// runs (hostwatch.Assemble, cellprocess.ManagerOptions) against cellEnv
// with the cell controller manager's certificate, until it is stopped.
func RunCellControllerManager(cellEnv *Cell, scheme *runtime.Scheme, o CellProcessOptions) *Process {
	gomega.Expect(o.CrashAfter).To(gomega.BeEmpty(), "CrashAfter is the cell scheduler's")
	if o.Config == nil {
		o.Config = cellEnv.ControllerManagerConfig()
	}
	return runCellProcess(scheme, o, policy.LeaseControllerManager, func(_ *Process, mgr manager.Manager, f *cellprocess.Flags, identity string) error {
		return hostwatch.Assemble(mgr, hostwatch.Options{LeaseNamespace: f.LeaseNamespace, StallBound: f.ProgressStallBound, Holder: identity})
	})
}

// RunHostwatch is RunCellControllerManager without the lifecycle of delegated Machines:
// only the hostwatch, as the same process. It is for specs about what the hostwatch does
// to what a lost or replaced host had, in which the Machines are to stay where they are.
func RunHostwatch(cellEnv *Cell, scheme *runtime.Scheme, o CellProcessOptions) *Process {
	if o.Config == nil {
		o.Config = cellEnv.ControllerManagerConfig()
	}
	return runCellProcess(scheme, o, policy.LeaseControllerManager, func(_ *Process, mgr manager.Manager, f *cellprocess.Flags, _ string) error {
		return (&hostwatch.Reconciler{Client: mgr.GetClient(), LeaseNamespace: f.LeaseNamespace,
			Config: cellconfig.NewReader(mgr.GetClient()).Get}).SetupWithManager(mgr)
	})
}

func runCellProcess(scheme *runtime.Scheme, o CellProcessOptions, electionID string,
	assemble func(*Process, manager.Manager, *cellprocess.Flags, string) error) *Process {
	if o.LeaseNamespace == "" {
		o.LeaseNamespace = runtimev1alpha1.DefaultHostLeaseNamespace
	}
	probes := ProbeAddress()
	p := newProcess(probes)
	// Every client of the process, its election lock's included, goes
	// through p: Kill and Pause act on all of them.
	o.Config = rest.CopyConfig(o.Config)
	limit := clientrate.Controllers
	if electionID == policy.LeaseScheduler {
		limit = clientrate.Scheduler
	}
	clientrate.Default(o.Config, limit)
	o.Config.Wrap(p.wrap)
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
	gomega.Expect(assemble(p, mgr, f, tenure.Identity())).To(gomega.Succeed())
	p.run(func(ctx context.Context) error { return cellprocess.StartManager(ctx, mgr, tenure) })
	return p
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
			gomega.Expect(p.Supervise()).To(gomega.Succeed(), "a cell process failed")
		}()
	}
	return func() {
		for _, p := range procs {
			p.Stop()
		}
	}
}
