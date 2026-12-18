// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags([]string{
		"--cell-kubeconfig=/etc/ectobase/cell-kubeconfig/kubeconfig",
		"--host-name=host-1", "--pool=pool-a", "--cpu=32", "--memory=128Gi",
		"--host-labels=zone=a,rack=r1",
		"--network-plugin-endpoint=unix:///run/ectobase/evpn.sock",
		"--network-plugin-endpoint=unix:///run/ectobase/routed.sock",
		"--volume-plugin-endpoint=unix:///run/ectobase/volume-plugin.sock",
		"--lease-duration=20s",
		"--call-timeout=5s",
		"--terminated-grace=45s",
		"--migration-poll-interval=250ms",
		"--storage-address=10.0.0.1",
		"--storage-address=fd00:10::1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.cellKubeconfig != "/etc/ectobase/cell-kubeconfig/kubeconfig" {
		t.Errorf("cell kubeconfig %q", c.cellKubeconfig)
	}
	o := c.options
	if o.HostName != "host-1" || o.Pool != "pool-a" {
		t.Errorf("host %q pool %q", o.HostName, o.Pool)
	}
	if o.Resources.Cpu().String() != "32" || o.Resources.Memory().String() != "128Gi" {
		t.Errorf("resources = %v", o.Resources)
	}
	if o.Labels["zone"] != "a" || o.Labels["rack"] != "r1" {
		t.Errorf("labels = %v", o.Labels)
	}
	if o.LeaseDuration != 20*time.Second || o.ResyncInterval != computelet.DefaultResyncInterval {
		t.Errorf("lease duration %v, resync %v", o.LeaseDuration, o.ResyncInterval)
	}
	if o.TerminatedGrace != 45*time.Second {
		t.Errorf("terminated grace %v", o.TerminatedGrace)
	}
	if o.MigrationPollInterval != 250*time.Millisecond {
		t.Errorf("migration poll interval %v", o.MigrationPollInterval)
	}
	if o.CallTimeout != 5*time.Second {
		t.Errorf("call timeout %v", o.CallTimeout)
	}
	if !slices.Equal(o.StorageAddresses, []string{"10.0.0.1", "fd00:10::1"}) {
		t.Errorf("storage addresses %v, want each --storage-address", o.StorageAddresses)
	}
	if o.LeaseNamespace != runtimev1alpha1.DefaultHostLeaseNamespace {
		t.Errorf("lease namespace = %q", o.LeaseNamespace)
	}
	if c.machineRuntime != "unix:///run/ectobase/machine-runtime.sock" || !slices.Equal(c.networkPlugins, []string{"unix:///run/ectobase/evpn.sock", "unix:///run/ectobase/routed.sock"}) {
		t.Errorf("endpoints %q %q, want each --network-plugin-endpoint", c.machineRuntime, c.networkPlugins)
	}
	if c.volumePlugin != "unix:///run/ectobase/volume-plugin.sock" {
		t.Errorf("volume plugin endpoint %q", c.volumePlugin)
	}
}

func TestParseFlagsRejects(t *testing.T) {
	base := []string{"--cell-kubeconfig=/etc/cell", "--host-name=host-1", "--pool=pool-a", "--cpu=32", "--memory=128Gi"}
	tests := map[string][]string{
		"no host name": {"--cell-kubeconfig=/etc/cell", "--pool=pool-a", "--cpu=32", "--memory=128Gi"},
		"no memory":    {"--cell-kubeconfig=/etc/cell", "--host-name=host-1", "--pool=pool-a", "--cpu=32"},
		// A cell component never uses in-cluster credentials.
		"no cell kubeconfig":    {"--host-name=host-1", "--pool=pool-a", "--cpu=32", "--memory=128Gi"},
		"--kubeconfig":          append(base, "--kubeconfig=/etc/pool"),
		"bad cpu":               append(base, "--cpu=lots"),
		"bad host label":        append(base, "--host-labels=zone"),
		"unknown flag":          append(base, "--bogus"),
		"empty plugin endpoint": append(base, "--network-plugin-endpoint="),
	}
	for name, args := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFlags(args); err == nil || strings.TrimSpace(err.Error()) == "" {
				t.Fatalf("parseFlags(%q) = %v, want an error", args, err)
			}
		})
	}
}

func TestParseFlagsVolumePluginIsOptional(t *testing.T) {
	c, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell", "--host-name=host-1", "--pool=pool-a", "--cpu=32", "--memory=128Gi"})
	if err != nil {
		t.Fatal(err)
	}
	if c.volumePlugin != "" {
		t.Errorf("volume plugin endpoint %q, want none by default", c.volumePlugin)
	}
	if c.options.StorageAddresses != nil {
		t.Errorf("storage addresses %v, want none by default (auto-detected)", c.options.StorageAddresses)
	}
	if c.options.HostLockFile != computelet.DefaultHostLockFile {
		t.Errorf("host lock file %q, want %q by default", c.options.HostLockFile, computelet.DefaultHostLockFile)
	}
}
