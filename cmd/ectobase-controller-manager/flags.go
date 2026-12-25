// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellauthority"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// config is the parsed command line.
type config struct {
	metricsAddr             string
	probeAddr               string
	leaderElect             bool
	leaderElectionNamespace string
	cellGrace               time.Duration
	providerLeaseNamespace  string
	cellHealthDeadline      time.Duration
	cellLeaseDurationMax    time.Duration
	advanceBackoff          time.Duration
	maxAdvanceBackoff       time.Duration
	migrationPrepareTimeout time.Duration
	migrationTimeout        time.Duration
	drainConcurrency        int
	maxClockSkew            time.Duration
	providerCAs             []string
	zap                     zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs, finish := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return finish()
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns the config.
func newFlagSet() (*flag.FlagSet, func() (*config, error)) {
	fs := flag.NewFlagSet("ectobase-controller-manager", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	fs.StringVar(&c.metricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to; 0 disables it.")
	fs.StringVar(&c.probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	// On by default: the instance controller's SingleWriter check, the
	// schedulers' assumed placements and the lifecycle controller's advance
	// each rely on one active controller-manager.
	fs.BoolVar(&c.leaderElect, "leader-elect", true, "Enable leader election, so only one replica reconciles at a time.")
	fs.StringVar(&c.leaderElectionNamespace, "leader-election-namespace", "", "Namespace for the leader-election lease; required when running outside a cluster with --leader-elect.")
	fs.DurationVar(&c.cellGrace, "cell-grace", cell.DefaultCellGrace, "How long a cell's heartbeat Lease must stay expired before it is Lost.")
	fs.StringVar(&c.providerLeaseNamespace, "provider-lease-namespace", runtimev1alpha1.DefaultProviderLeaseNamespace, "Namespace of the central providers' Leases (their --provider-lease-namespace).")
	fs.DurationVar(&c.cellHealthDeadline, "cell-health-deadline", cell.DefaultHealthDeadline, "How long a cell's health report may stand still before HealthReported turns False.")
	fs.DurationVar(&c.cellLeaseDurationMax, "cell-lease-duration-max", cell.DefaultLeaseDurationMax, "The longest heartbeat Lease duration of a cell that is trusted: a longer one counts as this long.")
	fs.DurationVar(&c.advanceBackoff, "advance-backoff", lifecycle.DefaultAdvanceBackoff, "Shortest time between two automatic advances of one Machine whose new epochs keep getting lost.")
	fs.DurationVar(&c.maxAdvanceBackoff, "max-advance-backoff", lifecycle.DefaultMaxAdvanceBackoff, "Longest time between two automatic advances of one Machine.")
	fs.DurationVar(&c.migrationPrepareTimeout, "migration-prepare-timeout", lifecycle.DefaultMigrationPrepareTimeout, "How long a planned move waits for its target before it rolls back: for a host, and a live one also for the grants and the endpoint there.")
	fs.DurationVar(&c.migrationTimeout, "migration-timeout", lifecycle.DefaultMigrationTimeout, "How long a live migration may take before it rolls back.")
	fs.IntVar(&c.drainConcurrency, "drain-concurrency", lifecycle.DefaultDrainConcurrency, "How many Machines of one cell leave a draining host at once; the draining hosts of a cell share it.")
	fs.DurationVar(&c.maxClockSkew, "max-clock-skew", cellauthority.DefaultMaxClockSkew, "The clock skew assumed between any two clocks of a cell and central; checked, with --cell-lease-duration-max and --cell-grace, against the timing of cells' execution authority at startup.")
	fs.Func("provider-cas", "Names of the providers' CAs, separated by commas: every cell lets in the providers of these. NAME is the tls.crt of the Secret ectobase-provider-ca-NAME in "+runtimev1alpha1.ProviderNamespace+".", func(s string) error {
		c.providerCAs = nil
		for _, name := range strings.Split(s, ",") {
			if name = strings.TrimSpace(name); name != "" {
				c.providerCAs = append(c.providerCAs, name)
			}
		}
		return nil
	})
	c.zap.BindFlags(fs)
	return fs, func() (*config, error) {
		switch {
		case c.cellGrace <= 0:
			return nil, errors.New("--cell-grace must be positive")
		case c.providerLeaseNamespace == "":
			return nil, errors.New("--provider-lease-namespace must not be empty")
		case c.cellHealthDeadline <= 0:
			return nil, errors.New("--cell-health-deadline must be positive")
		case c.cellLeaseDurationMax <= 0:
			return nil, errors.New("--cell-lease-duration-max must be positive")
		case c.advanceBackoff <= 0:
			return nil, errors.New("--advance-backoff must be positive")
		case c.maxAdvanceBackoff < c.advanceBackoff:
			return nil, errors.New("--max-advance-backoff must be at least --advance-backoff")
		case c.migrationPrepareTimeout <= 0:
			return nil, errors.New("--migration-prepare-timeout must be positive")
		case c.migrationTimeout < c.migrationPrepareTimeout:
			return nil, errors.New("--migration-timeout must be at least --migration-prepare-timeout")
		case c.drainConcurrency <= 0:
			return nil, errors.New("--drain-concurrency must be positive")
		case c.maxClockSkew < 0:
			return nil, errors.New("--max-clock-skew must not be negative")
		}
		// A cell's execution authority must run out on every consumer before
		// central may declare the cell lost (M2): unsafe timing fails startup.
		if err := cellauthority.SafeTiming(c.cellLeaseDurationMax, c.cellGrace, c.maxClockSkew); err != nil {
			return nil, fmt.Errorf("--cell-lease-duration-max, --cell-grace and --max-clock-skew: %w", err)
		}
		return c, nil
	}
}

// usage is the command line, as printed when it does not parse.
const usage = "usage: ectobase-controller-manager [--leader-elect=false] [--leader-election-namespace=NS] [--cell-grace=5m] [--provider-lease-namespace=NS] [--cell-health-deadline=100s] [--cell-lease-duration-max=2m] [--advance-backoff=10s] [--max-advance-backoff=5m] [--migration-prepare-timeout=5m] [--migration-timeout=30m] [--drain-concurrency=1] [--max-clock-skew=2s] [--provider-cas=NAME,...]"
