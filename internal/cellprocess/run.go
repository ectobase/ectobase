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
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/election"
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
func ManagerOptions(f *Flags, cfg *rest.Config, scheme *runtime.Scheme, electionID string) (ctrl.Options, error) {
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
			return client.New(cfg, options)
		},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{f.LeaseNamespace: {}, f.LeaderElectionNamespace: {}}},
		}},
	}
	lock, err := election.Lock(rest.CopyConfig(cfg), f.LeaderElectionNamespace, electionID, election.RenewDeadline)
	if err != nil {
		return ctrl.Options{}, fmt.Errorf("the leader-election lock: %w", err)
	}
	o.LeaderElectionResourceLockInterface = lock
	return o, nil
}

// Main runs the process name: it parses args, makes a manager on the cell
// (ManagerOptions), lets assemble add the process's controllers (given
// the manager, the flags and the election identity, which the progress
// Lease is held as), adds a
// liveness check, and runs the manager until a signal stops it. It exits
// with 0 on --help, 2 on bad flags, 1 on any other failure.
func Main(name, usage, electionID string, args []string, assemble func(ctrl.Manager, *Flags, string) error) {
	fs, finish := NewFlagSet(name)
	err := fs.Parse(args)
	var f *Flags
	if err == nil {
		f, err = finish()
	}
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, usage)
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
	opts, err := ManagerOptions(f, cfg, Scheme(), electionID)
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(cfg, opts)
	if err != nil {
		return fmt.Errorf("creating the manager: %w", err)
	}
	if err := assemble(mgr, f, opts.LeaderElectionResourceLockInterface.Identity()); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctx)
}
