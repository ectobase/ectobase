// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(nil)
	if err != nil {
		t.Fatal(err)
	}
	// The instance controller's SingleWriter check, the schedulers' assumed
	// placements and the lifecycle controller's advance each rely on one
	// active controller-manager.
	if !c.leaderElect {
		t.Error("leader election is off by default")
	}
	if c.cellGrace != cell.DefaultCellGrace || c.providerLeaseNamespace != runtimev1alpha1.DefaultProviderLeaseNamespace {
		t.Errorf("defaults: cell grace %v, provider leases in %q", c.cellGrace, c.providerLeaseNamespace)
	}
	if c.cellHealthDeadline != cell.DefaultHealthDeadline || c.cellLeaseDurationMax != cell.DefaultLeaseDurationMax {
		t.Errorf("defaults: health deadline %v, lease duration max %v", c.cellHealthDeadline, c.cellLeaseDurationMax)
	}
	if c.metricsAddr != ":8080" || c.probeAddr != ":8081" {
		t.Errorf("defaults: metrics %q, probes %q", c.metricsAddr, c.probeAddr)
	}
	if c.advanceBackoff != lifecycle.DefaultAdvanceBackoff || c.maxAdvanceBackoff != lifecycle.DefaultMaxAdvanceBackoff {
		t.Errorf("defaults: advance backoff %v up to %v", c.advanceBackoff, c.maxAdvanceBackoff)
	}

	c, err = parseFlags([]string{"--leader-elect=false", "--cell-grace=30s", "--provider-lease-namespace=leases", "--leader-election-namespace=kube-system",
		"--advance-backoff=2s", "--max-advance-backoff=1m", "--cell-health-deadline=40s", "--cell-lease-duration-max=30s"})
	if err != nil {
		t.Fatal(err)
	}
	if c.leaderElect || c.cellGrace != 30*time.Second || c.providerLeaseNamespace != "leases" || c.leaderElectionNamespace != "kube-system" ||
		c.advanceBackoff != 2*time.Second || c.maxAdvanceBackoff != time.Minute || c.cellHealthDeadline != 40*time.Second || c.cellLeaseDurationMax != 30*time.Second {
		t.Errorf("set: %+v", c)
	}
	c, err = parseFlags(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.migrationPrepareTimeout != lifecycle.DefaultMigrationPrepareTimeout || c.migrationTimeout != lifecycle.DefaultMigrationTimeout ||
		c.offlineStopTimeout != lifecycle.DefaultOfflineStopTimeout || c.drainConcurrency != lifecycle.DefaultDrainConcurrency {
		t.Errorf("migration defaults: %+v", c)
	}
	// The e2e timing (M2): authority 30 s, cell grace 90 s, 2 s of skew.
	c, err = parseFlags([]string{"--cell-lease-duration-max=30s", "--cell-grace=90s", "--max-clock-skew=2s"})
	if err != nil {
		t.Fatalf("the e2e timing: %v", err)
	}
	if c.maxClockSkew != 2*time.Second {
		t.Errorf("max clock skew %v", c.maxClockSkew)
	}
	c, err = parseFlags([]string{"--migration-prepare-timeout=1m", "--migration-timeout=10m", "--offline-stop-timeout=30s", "--drain-concurrency=3"})
	if err != nil {
		t.Fatal(err)
	}
	if c.migrationPrepareTimeout != time.Minute || c.migrationTimeout != 10*time.Minute || c.offlineStopTimeout != 30*time.Second || c.drainConcurrency != 3 {
		t.Errorf("migration flags: %+v", c)
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for name, args := range map[string][]string{
		"no cell grace":                          {"--cell-grace=0s"},
		"no provider lease namespace":            {"--provider-lease-namespace="},
		"no advance backoff":                     {"--advance-backoff=0s"},
		"negative advance backoff":               {"--advance-backoff=-1s"},
		"max below the backoff":                  {"--advance-backoff=1m", "--max-advance-backoff=30s"},
		"unknown flag":                           {"--bogus"},
		"no prepare timeout":                     {"--migration-prepare-timeout=0s"},
		"no migration timeout":                   {"--migration-timeout=0s"},
		"a migration shorter than its preparing": {"--migration-prepare-timeout=10m", "--migration-timeout=5m"},
		"no stop timeout":                        {"--offline-stop-timeout=0s"},
		"no drain concurrency":                   {"--drain-concurrency=0"},
		"no cell health deadline":                {"--cell-health-deadline=0s"},
		"no cell lease duration max":             {"--cell-lease-duration-max=0s"},
		"unsafe execution-authority timing":      {"--cell-lease-duration-max=2m", "--cell-grace=2s"},
		"a clock skew the grace cannot hold":     {"--cell-lease-duration-max=30s", "--cell-grace=30s", "--max-clock-skew=40s"},
		"negative clock skew":                    {"--max-clock-skew=-1s"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("%s: parseFlags accepted %v", name, args)
		}
	}
}

func TestUsageNamesTheLifecycleFlags(t *testing.T) {
	for _, flag := range []string{"--leader-elect", "--leader-election-namespace", "--cell-grace", "--provider-lease-namespace", "--advance-backoff", "--max-advance-backoff",
		"--migration-prepare-timeout", "--migration-timeout", "--offline-stop-timeout", "--drain-concurrency", "--cell-health-deadline", "--cell-lease-duration-max", "--max-clock-skew"} {
		if !strings.Contains(usage, flag+"=") {
			t.Errorf("the usage line does not name %s: %s", flag, usage)
		}
	}
}
