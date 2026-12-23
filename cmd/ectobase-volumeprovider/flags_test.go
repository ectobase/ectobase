// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/volumeprovider"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags([]string{
		"--pool=vpool-a", "--provisioner=ceph.ectobase.dev", "--capacity=10Ti",
		"--pool-labels=zone=a,rack=r1",
		"--reachable-from=zone in (a,b)",
		"--volume-runtime-endpoint=unix:///run/ectobase/ceph.sock",
		"--call-timeout=5s",
	})
	if err != nil {
		t.Fatal(err)
	}
	o := c.options
	if o.Pool != "vpool-a" || o.Provisioner != "ceph.ectobase.dev" || o.Capacity.String() != "10Ti" {
		t.Errorf("pool %q provisioner %q capacity %s", o.Pool, o.Provisioner, o.Capacity.String())
	}
	if o.Labels["zone"] != "a" || o.Labels["rack"] != "r1" {
		t.Errorf("labels = %v", o.Labels)
	}
	if o.ReachableFrom == nil || len(o.ReachableFrom.MatchExpressions) != 1 || o.ReachableFrom.MatchExpressions[0].Key != "zone" {
		t.Errorf("reachableFrom = %v", o.ReachableFrom)
	}
	if o.CallTimeout != 5*time.Second || o.ResyncInterval != volumeprovider.DefaultResyncInterval {
		t.Errorf("call timeout %v, resync %v", o.CallTimeout, o.ResyncInterval)
	}
	if o.DisableLeaderElection || o.LeaderElectionNamespace != volumeprovider.DefaultLeaderElectionNamespace {
		t.Errorf("leader election disabled %v, namespace %q; want on by default", o.DisableLeaderElection, o.LeaderElectionNamespace)
	}
	if o.ProviderLeaseNamespace != runtimev1alpha1.DefaultProviderLeaseNamespace {
		t.Errorf("provider Lease namespace %q, want the default", o.ProviderLeaseNamespace)
	}
	if c.volumeRuntime != "unix:///run/ectobase/ceph.sock" {
		t.Errorf("endpoint %q", c.volumeRuntime)
	}

	c, err = parseFlags([]string{"--pool=vpool-a", "--provisioner=p", "--capacity=1Ti", "--leader-elect=false"})
	if err != nil {
		t.Fatal(err)
	}
	if !c.options.DisableLeaderElection {
		t.Error("--leader-elect=false left leader election on")
	}
	if c.options.ReachableFrom != nil {
		t.Errorf("reachableFrom = %v without the flag, want nil: every pool", c.options.ReachableFrom)
	}
}

func TestParseFlagsRejects(t *testing.T) {
	base := []string{"--pool=vpool-a", "--provisioner=p", "--capacity=1Ti"}
	tests := map[string][]string{
		"no pool":                     {"--provisioner=p", "--capacity=1Ti"},
		"no provisioner":              {"--pool=vpool-a", "--capacity=1Ti"},
		"no capacity":                 {"--pool=vpool-a", "--provisioner=p"},
		"bad capacity":                append(base, "--capacity=lots"),
		"bad pool label":              append(base, "--pool-labels=zone"),
		"bad reachable-from":          append(base, "--reachable-from=zone in a"),
		"no provider Lease namespace": append(base, "--provider-lease-namespace="),
		"unknown flag":                append(base, "--bogus"),
	}
	for name, args := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFlags(args); err == nil || strings.TrimSpace(err.Error()) == "" {
				t.Fatalf("parseFlags(%q) = %v, want an error", args, err)
			}
		})
	}
}

// TestCellsConfig: the file's cells reach the options, and overlapping host
// ranges stop the process.
func TestCellsConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cells.yaml")
	load := func(ranges string) (*config, error) {
		content := "cells: [{name: a, uid: u-a, kubeconfig: a, hostRanges: [10.1.0.0/16]}, {name: b, uid: u-b, kubeconfig: b, hostRanges: [" + ranges + "]}]"
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return parseFlags([]string{"--pool=vpool-a", "--provisioner=p", "--capacity=1Ti", "--cells-config=" + path})
	}
	c, err := load("10.2.0.0/16")
	if err != nil || len(c.options.Cells) != 2 || c.options.Cells[1].UID != "u-b" {
		t.Errorf("two cells: %v", err)
	}
	if _, err := load("10.1.4.0/24"); err == nil || !strings.Contains(err.Error(), "overlaps") {
		t.Errorf("overlapping ranges: %v", err)
	}
}
