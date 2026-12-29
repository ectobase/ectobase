// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprocess

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/flaghelp"
	"github.com/ectobase/ectobase/pkg/manageroptions"
)

// Scheme is what a cell controller process reads and writes: the cell's
// runtime API and Leases.
func Scheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(runtimev1alpha1.AddToScheme(scheme))
	return scheme
}

// GracefulShutdownTimeout is how long a stopping process waits for its
// runnables (controller-runtime's default, set explicitly): the pod's
// terminationGracePeriodSeconds must exceed it (cell-controllers plan B7).
const GracefulShutdownTimeout = 15 * time.Second

// ClientTimeout bounds every request of the manager's client (not the
// cache's watches): a write that hangs is given up within half the renew
// deadline, so a deposed leader's write is not sent long after it lost the
// lead.
const ClientTimeout = election.RenewDeadline / 2

// ManagerOptions are the manager options of a process with flags f that
// elects on the Lease electionID, through cfg: Leases cached in the host
// Lease namespace and the election namespace only (the cell lets a
// controller list and watch them nowhere else), and a leader-election lock
// that emits no Events (a cell serves none, cell-apiserver spec §3.4) and
// is released when the process stops, so a successor takes over at once.
// The lock feeds the returned Tenure, and the manager's client sends its
// fencing token on every write but a Lease's (cell allocation and fencing
// design §3): before the tenure, and after it ended, the client sends no
// such write at all. Run the manager with StartManager, which stops it when
// the tenure ends.
func ManagerOptions(f *Flags, cfg *rest.Config, scheme *runtime.Scheme, electionID string) (ctrl.Options, *election.Tenure, error) {
	lock, tenure, err := election.FencedLock(rest.CopyConfig(cfg), f.LeaderElectionNamespace, electionID, election.RenewDeadline)
	if err != nil {
		return ctrl.Options{}, nil, fmt.Errorf("the leader-election lock: %w", err)
	}
	o := ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsserver.Options{BindAddress: f.MetricsAddr},
		HealthProbeBindAddress:        f.ProbeAddr,
		LeaderElection:                true,
		LeaderElectionID:              electionID,
		LeaderElectionNamespace:       f.LeaderElectionNamespace,
		LeaderElectionReleaseOnCancel: true,
		RenewDeadline:                 ptr.To(election.RenewDeadline),
		GracefulShutdownTimeout:       ptr.To(GracefulShutdownTimeout),
		NewClient: func(cfg *rest.Config, options client.Options) (client.Client, error) {
			cfg = rest.CopyConfig(cfg)
			cfg.Timeout = ClientTimeout
			cfg.Wrap(fencingtoken.Transport(tenure.Token, tenure.End))
			// controller-runtime hands over the HTTP client it shares with the
			// cache (cluster.New), built from the manager's config: with it,
			// the timeout and the token above would not apply. The client gets
			// its own, from cfg.
			options.HTTPClient = nil
			return client.New(cfg, options)
		},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{f.LeaseNamespace: {}, f.LeaderElectionNamespace: {}}},
		}},
		LeaderElectionResourceLockInterface: lock,
	}
	return o, tenure, nil
}

// StartManager runs mgr until ctx ends, or until tenure ends: then it stops
// mgr as a lost lead does, and returns why (wrapping
// election.ErrTenureChanged). controller-runtime itself stops only when the
// elector stops renewing, and client-go's elector renews on across a
// tenure change: it recreates a deleted Lease and leads on
// (election.Tenure).
func StartManager(ctx context.Context, mgr manager.Manager, tenure *election.Tenure) error {
	return startUntil(ctx, mgr, tenure.Done(), tenure.Err)
}

// startUntil runs mgr until ctx ends (it then waits for mgr, which shuts
// down gracefully) or until ended is closed: it then stops mgr and returns
// why() at once, without waiting for its runnables, as
// controller-runtime gives a lost lead no graceful shutdown either: a
// process whose tenure is over must not go on running its reconcilers. The
// process exits right after. A tenure that ends once ctx has ended is the
// process's own release of its Lease as it stops (the manager releases
// it on the way out): that stop goes on as it was asked. So does a
// manager that failed on its own: its answer, not a tenure change, is
// returned, also when the release of its Lease ended the tenure first
// (election.ErrReleased).
func startUntil(parent context.Context, mgr interface{ Start(context.Context) error }, ended <-chan struct{}, why func() error) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- mgr.Start(ctx) }()
	select {
	case <-ended:
		if parent.Err() != nil {
			return <-result
		}
		// A manager that failed on its own is reported as it failed (B7.4b
		// review, minor 12): it may have answered already, or be stopping
		// with the release of its Lease, which ends the tenure first.
		select {
		case err := <-result:
			if err != nil {
				return err
			}
			return why()
		default:
		}
		cancel()
		if err := why(); !errors.Is(err, election.ErrReleased) {
			return err
		}
		if err := <-result; err != nil {
			return err
		}
		return why()
	case err := <-result:
		return err
	}
}

// Main runs the process name: it parses args, makes a manager on the cell
// (ManagerOptions), lets assemble add the process's controllers (given
// the manager, the flags and the election identity, which the progress
// Lease is held as), adds a
// liveness check, and runs the manager until a signal stops it or its
// leadership tenure ends (StartManager). It exits
// with 0 on --help, 2 on bad flags, 1 on any other failure. cellAPI is
// the default client rate limit (NewFlagSet).
func Main(name, usage, electionID string, cellAPI clientrate.Limit, args []string, own Own, assemble func(ctrl.Manager, *Flags, string) error) {
	fs, finish := NewFlagSet(name, cellAPI, own)
	err := flaghelp.Parse(fs, args)
	var f *Flags
	if err == nil {
		f, err = finish()
	}
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, usage)
		fmt.Fprintln(os.Stderr, err)
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&f.Zap)))
	if err := run(ctrl.SetupSignalHandler(), f, electionID, assemble); err != nil {
		ctrl.Log.WithName("setup").Error(err, "running "+name)
		os.Exit(1)
	}
}

func run(ctx context.Context, f *Flags, electionID string, assemble func(ctrl.Manager, *Flags, string) error) error {
	cfg, err := clientcmd.BuildConfigFromFlags("", f.CellKubeconfig)
	if err != nil {
		return fmt.Errorf("loading the cell kubeconfig: %w", err)
	}
	f.CellAPI.Apply(cfg)
	opts, tenure, err := ManagerOptions(f, cfg, Scheme(), electionID)
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(cfg, manageroptions.WaitForServer(ctx, opts))
	if err != nil {
		return fmt.Errorf("creating the manager: %w", err)
	}
	if err := assemble(mgr, f, tenure.Identity()); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	return StartManager(ctx, mgr, tenure)
}
