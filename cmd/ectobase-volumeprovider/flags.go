// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"
)

// config is the parsed command line. Its volumeprovider options lack central's
// config and the VolumeRuntime connection, which main builds from kubeconfig
// and the endpoint.
type config struct {
	kubeconfig    string
	volumeRuntime string
	options       volumeprovider.Options
	zap           zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs := flag.NewFlagSet("ectobase-volumeprovider", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	var capacity, poolLabels, reachableFrom, cells string
	var leaderElect bool
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "Kubeconfig of central; empty uses the in-cluster config or $KUBECONFIG.")
	fs.StringVar(&c.options.Pool, "pool", "", "VolumePool this volumeprovider serves (required).")
	fs.StringVar(&c.options.Provisioner, "provisioner", "", "Provisioner of the VolumeClasses the pool serves (required).")
	fs.StringVar(&capacity, "capacity", "", "Total size the pool offers, e.g. 10Ti (required).")
	fs.StringVar(&poolLabels, "pool-labels", "", "Topology labels of the VolumePool, as k=v,k2=v2.")
	fs.StringVar(&reachableFrom, "reachable-from", "", "Label selector over ComputeCell labels: the cells from which the pool's volumes can be attached; empty means every cell.")
	fs.StringVar(&c.volumeRuntime, "volume-runtime-endpoint", "unix:///run/ectobase/volume-runtime.sock", "VolumeRuntime ERI endpoint: unix:///abs/path or tcp://host:port.")
	fs.DurationVar(&c.options.ResyncInterval, "resync-interval", volumeprovider.DefaultResyncInterval, "How often the endpoint is checked and the pool reported.")
	fs.DurationVar(&c.options.CallTimeout, "call-timeout", volumeprovider.DefaultCallTimeout, "How long one ERI call may take.")
	fs.DurationVar(&c.options.HandoverDeadline, "handover-deadline", volumeprovider.DefaultHandoverDeadline, "How long a live migration's target waits for the source's host to let go of a volume before the source is fenced.")
	// On by default: one volumeprovider is active per pool.
	fs.BoolVar(&leaderElect, "leader-elect", true, "Enable leader election, in central and in each cell, so one volumeprovider per pool is active.")
	fs.StringVar(&c.options.LeaderElectionNamespace, "leader-election-namespace", volumeprovider.DefaultLeaderElectionNamespace, "Namespace of the leader-election Lease in central.")
	fs.StringVar(&c.options.ProviderLeaseNamespace, "provider-lease-namespace", runtimev1alpha1.DefaultProviderLeaseNamespace, "Central namespace of the provider Lease this volumeprovider renews while it leads; must equal the controller manager's --provider-lease-namespace.")
	fs.StringVar(&c.options.MetricsBindAddress, "metrics-bind-address", "0", "Address the metrics endpoint binds to; 0 disables it.")
	fs.StringVar(&cells, "cells-config", "", "File with the cells this volumeprovider serves directly (YAML: cells: [{name, uid, kubeconfig, hostRanges}]); empty serves central alone.")
	c.zap.BindFlags(fs)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	if c.options.Pool == "" || c.options.Provisioner == "" || capacity == "" {
		return nil, errors.New("--pool, --provisioner and --capacity are required")
	}
	if c.options.ProviderLeaseNamespace == "" {
		return nil, errors.New("--provider-lease-namespace must not be empty")
	}
	q, err := resource.ParseQuantity(capacity)
	if err != nil {
		return nil, fmt.Errorf("--capacity: %w", err)
	}
	c.options.Capacity = q
	c.options.DisableLeaderElection = !leaderElect
	if cells != "" {
		if c.options.Cells, err = providercell.Load(cells); err != nil {
			return nil, fmt.Errorf("--cells-config: %w", err)
		}
	}
	if poolLabels != "" {
		set, err := labels.ConvertSelectorToLabelsMap(poolLabels)
		if err != nil {
			return nil, fmt.Errorf("--pool-labels: %w", err)
		}
		c.options.Labels = set
	}
	if reachableFrom != "" {
		sel, err := metav1.ParseToLabelSelector(reachableFrom)
		if err != nil {
			return nil, fmt.Errorf("--reachable-from: %w", err)
		}
		c.options.ReachableFrom = sel
	}
	return c, nil
}
