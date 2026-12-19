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

	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

// config is the parsed command line.
type config struct {
	centralKubeconfig       string
	cellKubeconfig          string
	cell                    string
	pool                    string
	leaseNamespace          string
	metricsAddr             string
	probeAddr               string
	leaderElect             bool
	leaderElectionNamespace string
	hostGrace               time.Duration
	lostHostQuarantine      time.Duration
	heartbeatDuration       time.Duration
	healthInterval          time.Duration
	healthJitter            time.Duration
	zap                     zap.Options
}

func parseFlags(args []string) (*config, error) {
	for _, a := range args {
		if a == "--" {
			break
		}
		name, _, _ := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if msg, ok := removed[name]; ok && strings.HasPrefix(a, "-") {
			return nil, errors.New(msg)
		}
	}
	fs, finish := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return finish()
}

// removed are flags of earlier brokers, rejected by name with what
// replaced them (a hard cutover; cell-controllers plan A D-A10, D-A13).
var removed = map[string]string{
	"pools":                     "--pools was replaced by --cell and --pool: a broker serves one cell and its one pool",
	"pool-lease-duration":       "--pool-lease-duration was removed: the heartbeat Lease is ectobase-cells/cell-<cell>, see --heartbeat-duration",
	"pool-lease-namespace":      "--pool-lease-namespace was removed: the heartbeat Lease is ectobase-cells/cell-<cell>",
	"central-credential-status": "--central-credential-status was removed: the credential status is read beside the token file of --central-kubeconfig (<tokenFile>.status.json)",
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns the config.
func newFlagSet() (*flag.FlagSet, func() (*config, error)) {
	fs := flag.NewFlagSet("ectobase-broker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	fs.StringVar(&c.centralKubeconfig, "central-kubeconfig", "", "Kubeconfig of central, as the cell's principal ectobase-cells/<cell>, with central's CA (required).")
	fs.StringVar(&c.cellKubeconfig, "cell-kubeconfig", "", "Kubeconfig of the cell-apiserver, with the broker's certificate (required). The broker reaches no other API of its cell.")
	fs.StringVar(&c.cell, "cell", "", "The ComputeCell this cell is (required).")
	fs.StringVar(&c.pool, "pool", "", "The cell's MachinePool, which its ComputeCell designates (required).")
	fs.StringVar(&c.leaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the hosts' Leases, which computelets renew.")
	fs.StringVar(&c.metricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to; 0 disables it.")
	fs.StringVar(&c.probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	// On by default: the host scheduler's assumed bindings live in one
	// process, so two running brokers could double-book a host.
	fs.BoolVar(&c.leaderElect, "leader-elect", true, "Enable leader election in the cell, so only one broker runs.")
	fs.StringVar(&c.leaderElectionNamespace, "leader-election-namespace", runtimev1alpha1.DefaultElectionNamespace, "Namespace of the leader-election Lease.")
	fs.DurationVar(&c.hostGrace, "host-grace", hostwatch.DefaultGrace, "How long a host's Lease must stay expired before the host is Lost.")
	fs.DurationVar(&c.lostHostQuarantine, "lost-host-quarantine", hostscheduler.DefaultLostHostQuarantine, "How long after it was declared Lost a host binds nothing, even once it is back in service; at least the storage backends' address-blocklist duration.")
	fs.DurationVar(&c.heartbeatDuration, "heartbeat-duration", broker.DefaultHeartbeatDuration, "Duration of the cell's heartbeat Lease in central (ectobase-cells/cell-<cell>); it is renewed every quarter of it.")
	fs.DurationVar(&c.healthInterval, "health-interval", broker.DefaultHealthInterval, "How often the cell's health is reported to its ComputeCell when nothing meaningful changed (a change is reported at once).")
	fs.DurationVar(&c.healthJitter, "health-jitter", broker.DefaultHealthJitter, "Bound of the per-cell jitter added to --health-interval.")
	c.zap.BindFlags(fs)
	return fs, func() (*config, error) {
		if c.centralKubeconfig == "" || c.cellKubeconfig == "" || c.cell == "" || c.pool == "" {
			return nil, errors.New("--central-kubeconfig, --cell-kubeconfig, --cell and --pool are required")
		}
		// A cell names a ComputeCell and its principal's ServiceAccount, a
		// pool a MachinePool and a label value: DNS-1123 labels. A name
		// central can never serve would keep the broker retrying forever.
		for flagName, v := range map[string]string{"--cell": c.cell, "--pool": c.pool} {
			if errs := validation.IsDNS1123Label(v); len(errs) > 0 {
				return nil, fmt.Errorf("%s: %q is not a DNS-1123 label: %s", flagName, v, strings.Join(errs, "; "))
			}
		}
		switch {
		case c.hostGrace <= 0:
			return nil, errors.New("--host-grace must be positive")
		case c.lostHostQuarantine <= 0:
			return nil, errors.New("--lost-host-quarantine must be positive")
		case c.heartbeatDuration < time.Second:
			return nil, errors.New("--heartbeat-duration must be at least 1s")
		// Central counts a longer Lease as only this long: the cell would
		// renew it too rarely to stay Connected.
		case c.heartbeatDuration > computev1alpha1.CellLeaseDurationMax:
			return nil, fmt.Errorf("--heartbeat-duration must be at most %s, the longest heartbeat Lease central trusts", computev1alpha1.CellLeaseDurationMax)
		case c.healthInterval <= 0:
			return nil, errors.New("--health-interval must be positive")
		case c.healthJitter < 0:
			return nil, errors.New("--health-jitter must not be negative")
		// A report that comes later than central's deadline turns
		// HealthReported False between two reports.
		case c.healthInterval+c.healthJitter >= computev1alpha1.CellHealthDeadline:
			return nil, fmt.Errorf("--health-interval plus --health-jitter must stay below %s, central's health deadline", computev1alpha1.CellHealthDeadline)
		// controller-runtime would fall back to the in-cluster namespace,
		// which a cell has no notion of.
		case c.leaderElect && c.leaderElectionNamespace == "":
			return nil, errors.New("--leader-election-namespace must not be empty with --leader-elect")
		}
		return c, nil
	}
}
