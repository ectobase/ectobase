// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"io"
	"strings"

	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// config is the parsed command line.
type config struct {
	centralKubeconfig       string
	pools                   sets.Set[string]
	leaseNamespace          string
	metricsAddr             string
	probeAddr               string
	leaderElect             bool
	leaderElectionNamespace string
	zap                     zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs := flag.NewFlagSet("ectobase-broker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	var pools string
	fs.StringVar(&c.centralKubeconfig, "central-kubeconfig", "", "Kubeconfig for the central cluster.")
	fs.StringVar(&pools, "pools", "", "Comma-separated pools this broker serves.")
	fs.StringVar(&c.leaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the hosts' Leases, which poollets renew.")
	fs.StringVar(&c.metricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to; 0 disables it.")
	fs.StringVar(&c.probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	// On by default: the host scheduler's assumed bindings live in one
	// process, so two running brokers could double-book a host.
	fs.BoolVar(&c.leaderElect, "leader-elect", true, "Enable leader election in the pool cluster, so only one broker runs.")
	fs.StringVar(&c.leaderElectionNamespace, "leader-election-namespace", "", "Namespace for the leader-election lease; required outside a cluster with --leader-elect.")
	c.zap.BindFlags(fs)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	c.pools = sets.New[string]()
	for _, p := range strings.Split(pools, ",") {
		if p = strings.TrimSpace(p); p != "" {
			c.pools.Insert(p)
		}
	}
	if c.centralKubeconfig == "" || c.pools.Len() == 0 {
		return nil, errors.New("--central-kubeconfig and --pools are required")
	}
	return c, nil
}
