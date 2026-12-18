// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a, pool-b"})
	if err != nil {
		t.Fatal(err)
	}
	if c.cellKubeconfig != "/etc/cell" {
		t.Errorf("cell kubeconfig %q", c.cellKubeconfig)
	}
	if c.centralKubeconfig != "/etc/central" || c.pools.Len() != 2 || !c.pools.HasAll("pool-a", "pool-b") {
		t.Errorf("central %q pools %v", c.centralKubeconfig, c.pools)
	}
	if c.leaseNamespace != runtimev1alpha1.DefaultHostLeaseNamespace {
		t.Errorf("lease namespace = %q", c.leaseNamespace)
	}
	// Two brokers of one cell would each bind instances to the same
	// host's last room: only the leader may run.
	if c.leaderElectionNamespace != runtimev1alpha1.DefaultElectionNamespace {
		t.Errorf("--leader-election-namespace defaults to %q, want %q", c.leaderElectionNamespace, runtimev1alpha1.DefaultElectionNamespace)
	}
	if !c.leaderElect {
		t.Error("leader election is off by default")
	}
}

func TestParseFlagsLeaderElectionCanBeTurnedOff(t *testing.T) {
	c, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--leader-elect=false"})
	if err != nil {
		t.Fatal(err)
	}
	if c.leaderElect {
		t.Error("--leader-elect=false left leader election on")
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for name, args := range map[string][]string{
		"no central kubeconfig":   {"--cell-kubeconfig=/etc/cell", "--pools=pool-a"},
		"no cell kubeconfig":      {"--central-kubeconfig=/etc/central", "--pools=pool-a"},
		"no pools":                {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools= ,"},
		"unknown flag":            {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--bogus"},
		"no host grace":           {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--host-grace=0s"},
		"no lost-host quarantine": {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--lost-host-quarantine=0s"},
		"a sub-second pool lease": {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--pool-lease-duration=500ms"},
		"no pool lease namespace": {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--pool-lease-namespace="},
		"no election namespace":   {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--leader-election-namespace="},
		// A pool name is a MachinePool name and a label value: a DNS-1123
		// label. Central would never serve a pool named otherwise, and the
		// broker would retry attaching central forever.
		"a 64-character pool":       {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=" + strings.Repeat("p", 64)},
		"an uppercase pool":         {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=Pool_A"},
		"an empty pool in the list": {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a,,pool-b"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("%s: parseFlags accepted %v", name, args)
		}
	}
}

func TestParseFlagsRecovery(t *testing.T) {
	c, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a"})
	if err != nil {
		t.Fatal(err)
	}
	if c.hostGrace != hostwatch.DefaultGrace || c.poolLeaseDuration != broker.DefaultPoolLeaseDuration ||
		c.poolLeaseNamespace != runtimev1alpha1.DefaultPoolLeaseNamespace || c.lostHostQuarantine != 3*time.Hour {
		t.Errorf("defaults: host grace %v, pool lease %v in %q, lost-host quarantine %v", c.hostGrace, c.poolLeaseDuration, c.poolLeaseNamespace, c.lostHostQuarantine)
	}
	c, err = parseFlags([]string{"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a",
		"--host-grace=30s", "--pool-lease-duration=8s", "--pool-lease-namespace=leases", "--lost-host-quarantine=6h"})
	if err != nil {
		t.Fatal(err)
	}
	if c.hostGrace != 30*time.Second || c.poolLeaseDuration != 8*time.Second || c.poolLeaseNamespace != "leases" || c.lostHostQuarantine != 6*time.Hour {
		t.Errorf("set: host grace %v, pool lease %v in %q, lost-host quarantine %v", c.hostGrace, c.poolLeaseDuration, c.poolLeaseNamespace, c.lostHostQuarantine)
	}
}

func TestParseFlagsEmptyElectionNamespaceWithoutLeaderElection(t *testing.T) {
	if _, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pools=pool-a", "--leader-elect=false", "--leader-election-namespace="}); err != nil {
		t.Fatalf("an unused empty namespace: %v", err)
	}
}

func TestParseFlagsNamesWhatIsRequired(t *testing.T) {
	_, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--pools=pool-a"})
	if err == nil || err.Error() != "--central-kubeconfig, --cell-kubeconfig and --pools are required" {
		t.Errorf("parseFlags without --cell-kubeconfig: %v", err)
	}
}
