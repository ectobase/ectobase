// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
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

// TestCells: a provider that serves cells has to keep which ones it knows.
func TestCells(t *testing.T) {
	args := []string{"--pool=vpool-a", "--provisioner=p", "--capacity=1Ti", "--cell-certificate-dir=/certs", "--known-cells=/known", "--known-cells-configmap=ns/known"}
	c, err := parseFlags(args)
	if err != nil {
		t.Fatal(err)
	}
	if c.cells.CertificateDir != "/certs" || c.cells.KnownCells != "/known" || c.cells.ConfigMap.String() != "ns/known" {
		t.Errorf("the cells %+v", c.cells)
	}
	if _, err := parseFlags(args[:len(args)-1]); err == nil {
		t.Error("cells that are kept nowhere were accepted")
	}
}
