// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellprocess is what the cell's controller processes besides the
// broker share (cell-controllers spec §5.1): the cell scheduler
// (cmd/ectobase-cell-scheduler) and the cell controller manager
// (cmd/ectobase-cell-controller-manager) take the same flags, run one
// manager on the cell-apiserver under their own certificate, elect on their
// own Lease and renew their own progress Lease, both in
// runtimev1alpha1.DefaultElectionNamespace.
package cellprocess

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/progress"
)

// Flags is a parsed command line (cell-controllers plan B D-B8).
type Flags struct {
	CellKubeconfig          string
	LeaseNamespace          string
	LeaderElectionNamespace string
	ProgressStallBound      time.Duration
	MetricsAddr             string
	ProbeAddr               string
	Zap                     zap.Options
	// CellAPI is --cell-api-qps and --cell-api-burst: the client-side rate
	// limit of every client of the cell-apiserver (clientrate).
	CellAPI clientrate.Limit
}

// Own registers a process's own flags, beyond the ones it shares with the
// other cell controller (Flags), on its flag set and returns their check,
// run once they are parsed. Nil: the process has none.
type Own func(*flag.FlagSet) func() error

// NewFlagSet returns the flags of the process name, with its own, and a
// function that checks them once parsed and returns the shared ones.
// cellAPI is the default of --cell-api-qps and --cell-api-burst.
func NewFlagSet(name string, cellAPI clientrate.Limit, own Own) (*flag.FlagSet, func() (*Flags, error)) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := &Flags{}
	fs.StringVar(&f.CellKubeconfig, "cell-kubeconfig", "", "Kubeconfig of the cell-apiserver, with this process's certificate (required). It reaches no other API.")
	fs.StringVar(&f.LeaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the hosts' Leases, which computelets renew.")
	// Always on: two replicas without it would both bind, and renew one
	// progress Lease. The flag stays so a command line may say so.
	leaderElect := true
	fs.BoolVar(&leaderElect, "leader-elect", true, "Leader election in the cell; it cannot be turned off.")
	fs.StringVar(&f.LeaderElectionNamespace, "leader-election-namespace", runtimev1alpha1.DefaultElectionNamespace, "Namespace of the leader-election and progress Leases; the cell allows only "+runtimev1alpha1.DefaultElectionNamespace+".")
	fs.DurationVar(&f.ProgressStallBound, "progress-stall-bound", progress.DefaultStallBound, "How long one reconcile may be in flight before the process stops renewing its progress Lease.")
	fs.StringVar(&f.MetricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to; 0 disables it.")
	fs.StringVar(&f.ProbeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	f.CellAPI.Register(fs, "cell-api", "the cell-apiserver", cellAPI)
	f.Zap.BindFlags(fs)
	check := func() error { return nil }
	if own != nil {
		check = own(fs)
	}
	return fs, func() (*Flags, error) {
		switch {
		case !leaderElect:
			return nil, errors.New("--leader-elect=false is refused: the cell requires leader election, so only one replica of a process runs")
		case f.CellKubeconfig == "":
			return nil, errors.New("--cell-kubeconfig is required")
		case f.LeaseNamespace == "":
			return nil, errors.New("--lease-namespace must not be empty")
		case f.ProgressStallBound <= 0:
			return nil, errors.New("--progress-stall-bound must be positive")
		// The cell's permission matrix lets the controllers write their
		// election and progress Leases there and nowhere else (spec §5.3).
		case f.LeaderElectionNamespace != runtimev1alpha1.DefaultElectionNamespace:
			return nil, fmt.Errorf("--leader-election-namespace must be %s: the cell admits the controllers' Leases only there", runtimev1alpha1.DefaultElectionNamespace)
		}
		if err := f.CellAPI.Check("cell-api"); err != nil {
			return nil, err
		}
		if err := check(); err != nil {
			return nil, err
		}
		return f, nil
	}
}
