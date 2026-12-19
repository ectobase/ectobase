// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"
	"time"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

// required are the flags every command line needs.
var required = []string{"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--cell=cell-a", "--pool=pool-a"}

func with(args ...string) []string { return append(append([]string{}, required...), args...) }

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(required)
	if err != nil {
		t.Fatal(err)
	}
	if c.cellKubeconfig != "/etc/cell" || c.centralKubeconfig != "/etc/central" {
		t.Errorf("cell kubeconfig %q, central %q", c.cellKubeconfig, c.centralKubeconfig)
	}
	if c.cell != "cell-a" || c.pool != "pool-a" {
		t.Errorf("cell %q pool %q", c.cell, c.pool)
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
	c, err := parseFlags(with("--leader-elect=false"))
	if err != nil {
		t.Fatal(err)
	}
	if c.leaderElect {
		t.Error("--leader-elect=false left leader election on")
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for name, args := range map[string][]string{
		"no central kubeconfig":   {"--cell-kubeconfig=/etc/cell", "--cell=cell-a", "--pool=pool-a"},
		"no cell kubeconfig":      {"--central-kubeconfig=/etc/central", "--cell=cell-a", "--pool=pool-a"},
		"no cell":                 {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--pool=pool-a"},
		"no pool":                 {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--cell=cell-a"},
		"unknown flag":            with("--bogus"),
		"no host grace":           with("--host-grace=0s"),
		"no lost-host quarantine": with("--lost-host-quarantine=0s"),
		"a sub-second heartbeat":  with("--heartbeat-duration=500ms"),
		"no health interval":      with("--health-interval=0s"),
		"a negative jitter":       with("--health-jitter=-1s"),
		// Central trusts a heartbeat Lease up to 2m and a health report
		// within 100s (the API's defaults).
		"a heartbeat longer than central trusts": with("--heartbeat-duration=2m1s"),
		"health reports past the deadline":       with("--health-interval=90s", "--health-jitter=10s"),
		"no election namespace":                  with("--leader-election-namespace="),
		// A pool is a MachinePool name and a label value, a cell a
		// ComputeCell name and part of a ServiceAccount's: DNS-1123 labels.
		"a 64-character pool": {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--cell=cell-a", "--pool=" + strings.Repeat("p", 64)},
		"an uppercase pool":   {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--cell=cell-a", "--pool=Pool_A"},
		"two pools":           {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--cell=cell-a", "--pool=pool-a,pool-b"},
		"an uppercase cell":   {"--central-kubeconfig=/etc/central", "--cell-kubeconfig=/etc/cell", "--cell=Cell_A", "--pool=pool-a"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("%s: parseFlags accepted %v", name, args)
		}
	}
}

// The pool Lease flags are gone (hard cutover): naming one says what
// replaced it.
func TestParseFlagsNamesWhatReplacedTheRemovedFlags(t *testing.T) {
	for flag, want := range map[string]string{
		"--pools=pool-a":                     "was replaced by --cell and --pool",
		"--pool-lease-duration=40s":          "the heartbeat Lease is ectobase-cells/cell-<cell>",
		"--pool-lease-namespace=ectobase-ns": "the heartbeat Lease is ectobase-cells/cell-<cell>",
		"--central-credential-status=/x":     "beside the token file of --central-kubeconfig",
	} {
		_, err := parseFlags(with(flag))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want it to say %q", flag, err, want)
		}
	}
}

func TestParseFlagsRecovery(t *testing.T) {
	c, err := parseFlags(required)
	if err != nil {
		t.Fatal(err)
	}
	if c.hostGrace != hostwatch.DefaultGrace || c.heartbeatDuration != broker.DefaultHeartbeatDuration || c.lostHostQuarantine != 3*time.Hour ||
		c.healthInterval != 30*time.Second || c.healthJitter != 10*time.Second {
		t.Errorf("defaults: host grace %v, heartbeat %v, lost-host quarantine %v, health %v ± %v",
			c.hostGrace, c.heartbeatDuration, c.lostHostQuarantine, c.healthInterval, c.healthJitter)
	}
	c, err = parseFlags(with("--host-grace=30s", "--heartbeat-duration=8s", "--lost-host-quarantine=6h", "--health-interval=1m", "--health-jitter=0s"))
	if err != nil {
		t.Fatal(err)
	}
	if c.hostGrace != 30*time.Second || c.heartbeatDuration != 8*time.Second || c.lostHostQuarantine != 6*time.Hour ||
		c.healthInterval != time.Minute || c.healthJitter != 0 {
		t.Errorf("set: host grace %v, heartbeat %v, lost-host quarantine %v, health %v ± %v",
			c.hostGrace, c.heartbeatDuration, c.lostHostQuarantine, c.healthInterval, c.healthJitter)
	}
}

func TestParseFlagsEmptyElectionNamespaceWithoutLeaderElection(t *testing.T) {
	if _, err := parseFlags(with("--leader-elect=false", "--leader-election-namespace=")); err != nil {
		t.Fatalf("an unused empty namespace: %v", err)
	}
}

func TestParseFlagsNamesWhatIsRequired(t *testing.T) {
	_, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--cell=cell-a", "--pool=pool-a"})
	if err == nil || err.Error() != "--central-kubeconfig, --cell-kubeconfig, --cell and --pool are required" {
		t.Errorf("parseFlags without --cell-kubeconfig: %v", err)
	}
}

// The limits are the API's: a heartbeat of exactly the longest trusted
// Lease, and health reports just within the deadline, are accepted.
func TestParseFlagsAtTheLimits(t *testing.T) {
	if _, err := parseFlags(with("--heartbeat-duration="+computev1alpha1.CellLeaseDurationMax.String(), "--health-interval=89s", "--health-jitter=10s")); err != nil {
		t.Fatal(err)
	}
}
