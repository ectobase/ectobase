// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// config is the parsed command line. Its networkprovider options lack
// central's config, the NetworkRuntime connection and the hooks, which main
// builds.
type config struct {
	kubeconfig     string
	networkRuntime string
	options        networkprovider.Options
	zap            zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs := flag.NewFlagSet("ectobase-networkprovider", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	var leaderElect bool
	var cells string
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "Kubeconfig of central; empty uses the in-cluster config or $KUBECONFIG.")
	fs.StringVar(&c.options.Plugin, "plugin", "", "Network plugin served: the runtime.ectobase.dev/provider label (spec.pluginRef.name) of its NetworkAttachments, its Fence enforcer name and its provider Lease (required).")
	fs.StringVar(&c.networkRuntime, "network-runtime-endpoint", "unix:///run/ectobase/network-runtime.sock", "NetworkRuntime ERI endpoint: unix:///abs/path or tcp://host:port.")
	fs.DurationVar(&c.options.ResyncInterval, "resync-interval", networkprovider.DefaultResyncInterval, "How often the endpoint is checked and each Ready grant committed again.")
	fs.DurationVar(&c.options.CallTimeout, "call-timeout", networkprovider.DefaultCallTimeout, "How long one ERI call may take.")
	// On by default: one networkprovider is active per plugin.
	fs.BoolVar(&leaderElect, "leader-elect", true, "Enable leader election, in central and in each cell, so one networkprovider per plugin is active.")
	fs.StringVar(&c.options.LeaderElectionNamespace, "leader-election-namespace", networkprovider.DefaultLeaderElectionNamespace, "Namespace of the leader-election Lease in central.")
	fs.StringVar(&c.options.ProviderLeaseNamespace, "provider-lease-namespace", runtimev1alpha1.DefaultProviderLeaseNamespace, "Central namespace of the provider Lease this networkprovider renews while it leads; must equal the controller manager's --provider-lease-namespace.")
	fs.StringVar(&c.options.MetricsBindAddress, "metrics-bind-address", "0", "Address the metrics endpoint binds to; 0 disables it.")
	fs.StringVar(&cells, "cells-config", "", "File with the cells this networkprovider serves directly (YAML: cells: [{name, uid, kubeconfig, hostRanges}]); empty serves central alone.")
	c.zap.BindFlags(fs)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if c.options.Plugin == "" {
		return nil, errors.New("--plugin is required")
	}
	if c.options.ProviderLeaseNamespace == "" {
		return nil, errors.New("--provider-lease-namespace must not be empty")
	}
	c.options.DisableLeaderElection = !leaderElect
	if cells != "" {
		var err error
		if c.options.Cells, err = providercell.Load(cells); err != nil {
			return nil, fmt.Errorf("--cells-config: %w", err)
		}
	}
	return c, nil
}
