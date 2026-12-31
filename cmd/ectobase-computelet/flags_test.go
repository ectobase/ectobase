// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/pkg/computelet"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags([]string{
		"--cell-kubeconfig=/etc/ectobase/cell-kubeconfig/kubeconfig",
		"--host-name=host-1", "--cpu=32", "--memory=128Gi",
		"--host-labels=zone=a,rack=r1",
		"--cell-api-qps=20", "--cell-api-burst=40",
		"--plugin-dir=/run/plugins",
		"--lease-duration=20s",
		"--restage-interval=10s",
		"--call-timeout=5s",
		"--probe-period=4s",
		"--probe-timeout=3s",
		"--probe-failure-threshold=2",
		"--runtime-stall-threshold=5",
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
	if c.cellAPI != (clientrate.Limit{QPS: 20, Burst: 40}) {
		t.Errorf("cell API limit %+v, want the supplied limits", c.cellAPI)
	}
	o := c.options
	if o.HostName != "host-1" {
		t.Errorf("host %q", o.HostName)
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
	if o.RestageInterval != 10*time.Second {
		t.Errorf("restage interval %v, want 10s", o.RestageInterval)
	}
	if o.ProbePeriod != 4*time.Second || o.ProbeTimeout != 3*time.Second || o.ProbeFailureThreshold != 2 || o.RuntimeStallThreshold != 5 {
		t.Errorf("probe period %v, timeout %v, failure threshold %d, stall threshold %d", o.ProbePeriod, o.ProbeTimeout, o.ProbeFailureThreshold, o.RuntimeStallThreshold)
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
	if c.machineRuntime != "unix:///run/ectobase/machine-runtime.sock" {
		t.Errorf("MachineRuntime endpoint %q", c.machineRuntime)
	}
	if o.PluginDir != "/run/plugins" {
		t.Errorf("plugin directory %q", o.PluginDir)
	}
}

func TestParseFlagsRejects(t *testing.T) {
	base := []string{"--cell-kubeconfig=/etc/cell", "--host-name=host-1", "--cpu=32", "--memory=128Gi"}
	tests := map[string][]string{
		"no host name": {"--cell-kubeconfig=/etc/cell", "--cpu=32", "--memory=128Gi"},
		"no memory":    {"--cell-kubeconfig=/etc/cell", "--host-name=host-1", "--cpu=32"},
		// A cell component never uses in-cluster credentials.
		"no cell kubeconfig":  {"--host-name=host-1", "--cpu=32", "--memory=128Gi"},
		"--kubeconfig":        append(base, "--kubeconfig=/etc/cell"),
		"bad cpu":             append(base, "--cpu=lots"),
		"bad host label":      append(base, "--host-labels=zone"),
		"unknown flag":        append(base, "--bogus"),
		"relative plugin dir": append(base, "--plugin-dir=plugins"),
		"no threshold":        append(base, "--probe-failure-threshold=0"),
		"no stall threshold":  append(base, "--runtime-stall-threshold=0"),
		"no plugin dir":       append(base, "--plugin-dir="),
	}
	for name, args := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFlags(args); err == nil || strings.TrimSpace(err.Error()) == "" {
				t.Fatalf("parseFlags(%q) = %v, want an error", args, err)
			}
		})
	}
}

func TestParseFlagsDefaults(t *testing.T) {
	c, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell", "--host-name=host-1", "--cpu=32", "--memory=128Gi"})
	if err != nil {
		t.Fatal(err)
	}
	if c.cellAPI != clientrate.Host {
		t.Errorf("cell API limit %+v, want %+v by default", c.cellAPI, clientrate.Host)
	}
	if c.options.PluginDir != computelet.DefaultPluginDir {
		t.Errorf("plugin directory %q, want %q by default", c.options.PluginDir, computelet.DefaultPluginDir)
	}
	if c.options.StorageAddresses != nil {
		t.Errorf("storage addresses %v, want none by default (auto-detected)", c.options.StorageAddresses)
	}
	if c.options.HostLockFile != computelet.DefaultHostLockFile {
		t.Errorf("host lock file %q, want %q by default", c.options.HostLockFile, computelet.DefaultHostLockFile)
	}
}

// The chart gives the node's address as it is, IPv6 without brackets.
func TestParseConsoleAddress(t *testing.T) {
	for in, want := range map[string]string{"10.0.0.1:9444": "10.0.0.1:9444", "fd00::1:9444": "[fd00::1]:9444", "[fd00::1]:9444": "[fd00::1]:9444", "": ""} {
		c, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell", "--host-name=host-1", "--cpu=32", "--memory=128Gi", "--console-address=" + in})
		if err != nil || c.options.ConsoleAddress != want {
			t.Errorf("%q: %+v, %v, want %q", in, c, err, want)
		}
	}
}
