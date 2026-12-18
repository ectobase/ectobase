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

	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

// config is the parsed command line.
type config struct {
	centralKubeconfig       string
	cellKubeconfig          string
	pools                   sets.Set[string]
	leaseNamespace          string
	metricsAddr             string
	probeAddr               string
	leaderElect             bool
	leaderElectionNamespace string
	hostGrace               time.Duration
	lostHostQuarantine      time.Duration
	poolLeaseDuration       time.Duration
	poolLeaseNamespace      string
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
	fs := flag.NewFlagSet("ectobase-broker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	var pools string
	fs.StringVar(&c.centralKubeconfig, "central-kubeconfig", "", "Kubeconfig for the central cluster.")
	fs.StringVar(&c.cellKubeconfig, "cell-kubeconfig", "", "Kubeconfig of the cell-apiserver, with the broker's certificate (required). The broker reaches no other API of its cell.")
	fs.StringVar(&pools, "pools", "", "Comma-separated pools this broker serves.")
	fs.StringVar(&c.leaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the hosts' Leases, which computelets renew.")
	fs.StringVar(&c.metricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to; 0 disables it.")
	fs.StringVar(&c.probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	// On by default: the host scheduler's assumed bindings live in one
	// process, so two running brokers could double-book a host.
	fs.BoolVar(&c.leaderElect, "leader-elect", true, "Enable leader election in the cell, so only one broker runs.")
	fs.StringVar(&c.leaderElectionNamespace, "leader-election-namespace", runtimev1alpha1.DefaultElectionNamespace, "Namespace of the leader-election Lease.")
	fs.DurationVar(&c.hostGrace, "host-grace", hostwatch.DefaultGrace, "How long a host's Lease must stay expired before the host is Lost.")
	fs.DurationVar(&c.lostHostQuarantine, "lost-host-quarantine", hostscheduler.DefaultLostHostQuarantine, "How long after it was declared Lost a host binds nothing, even once it is back in service; at least the storage backends' address-blocklist duration.")
	fs.DurationVar(&c.poolLeaseDuration, "pool-lease-duration", broker.DefaultPoolLeaseDuration, "Duration of each served pool's Lease in central; it is renewed every quarter of it.")
	fs.StringVar(&c.poolLeaseNamespace, "pool-lease-namespace", runtimev1alpha1.DefaultPoolLeaseNamespace, "Central namespace of the pools' Leases.")
	c.zap.BindFlags(fs)
	return fs, func() (*config, error) {
		if c.centralKubeconfig == "" || c.cellKubeconfig == "" || strings.TrimSpace(pools) == "" {
			return nil, errors.New("--central-kubeconfig, --cell-kubeconfig and --pools are required")
		}
		// A pool is a MachinePool, whose name is a DNS-1123 label, and is
		// selected by a label value. A name central can never serve would
		// keep the broker retrying to attach central while its Lease says
		// the pool is healthy.
		c.pools = sets.New[string]()
		for _, p := range strings.Split(pools, ",") {
			p = strings.TrimSpace(p)
			if errs := validation.IsDNS1123Label(p); len(errs) > 0 {
				return nil, fmt.Errorf("--pools: %q is not a pool name: %s", p, strings.Join(errs, "; "))
			}
			c.pools.Insert(p)
		}
		switch {
		case c.hostGrace <= 0:
			return nil, errors.New("--host-grace must be positive")
		case c.lostHostQuarantine <= 0:
			return nil, errors.New("--lost-host-quarantine must be positive")
		case c.poolLeaseDuration < time.Second:
			return nil, errors.New("--pool-lease-duration must be at least 1s")
		case c.poolLeaseNamespace == "":
			return nil, errors.New("--pool-lease-namespace must not be empty")
		// controller-runtime would fall back to the in-cluster namespace,
		// which a cell has no notion of.
		case c.leaderElect && c.leaderElectionNamespace == "":
			return nil, errors.New("--leader-election-namespace must not be empty with --leader-elect")
		}
		return c, nil
	}
}
