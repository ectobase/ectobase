// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/networkprovider"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags([]string{
		"--plugin=evpn.ectobase.dev",
		"--network-runtime-endpoint=unix:///run/ectobase/evpn.sock",
		"--call-timeout=5s",
	})
	if err != nil {
		t.Fatal(err)
	}
	o := c.options
	if o.Plugin != "evpn.ectobase.dev" || c.networkRuntime != "unix:///run/ectobase/evpn.sock" {
		t.Errorf("plugin %q endpoint %q", o.Plugin, c.networkRuntime)
	}
	if o.CallTimeout != 5*time.Second || o.ResyncInterval != networkprovider.DefaultResyncInterval {
		t.Errorf("call timeout %v, resync %v", o.CallTimeout, o.ResyncInterval)
	}
	if o.DisableLeaderElection || o.LeaderElectionNamespace != networkprovider.DefaultLeaderElectionNamespace {
		t.Errorf("leader election disabled %v, namespace %q; want on by default", o.DisableLeaderElection, o.LeaderElectionNamespace)
	}
	if o.ProviderLeaseNamespace != runtimev1alpha1.DefaultProviderLeaseNamespace {
		t.Errorf("provider Lease namespace %q, want the default", o.ProviderLeaseNamespace)
	}

	c, err = parseFlags([]string{"--plugin=evpn.ectobase.dev", "--leader-elect=false", "--provider-lease-namespace=leases"})
	if err != nil {
		t.Fatal(err)
	}
	if !c.options.DisableLeaderElection {
		t.Error("--leader-elect=false left leader election on")
	}
	if c.options.ProviderLeaseNamespace != "leases" {
		t.Errorf("--provider-lease-namespace=leases gave %q", c.options.ProviderLeaseNamespace)
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for name, args := range map[string][]string{
		"unknown flag":                {"--plugin=evpn.ectobase.dev", "--bogus"},
		"no provider Lease namespace": {"--plugin=evpn.ectobase.dev", "--provider-lease-namespace="},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFlags(args); err == nil || strings.TrimSpace(err.Error()) == "" {
				t.Fatalf("parseFlags(%q) = %v, want an error", args, err)
			}
		})
	}
	if _, err := parseFlags(nil); err == nil || err.Error() != "--plugin is required" {
		t.Fatalf("no plugin: %v, want --plugin is required", err)
	}
}

// TestAnyPool: the binary's hooks allow every pool and a live migration,
// prepare a context naming the plugin and the grant, and release nothing.
func TestAnyPool(t *testing.T) {
	h := anyPool{plugin: "evpn"}
	na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{UID: "na-uid"}}
	topology, live, err := h.Constrain(context.Background(), na)
	if err != nil || len(topology) != 0 || !live {
		t.Errorf("Constrain = %v, %v, %v; want any pool, live migration", topology, live, err)
	}
	ctx, err := h.Prepare(context.Background(), na)
	if err != nil || string(ctx) != "evpn/na-uid" {
		t.Errorf("Prepare = %q, %v", ctx, err)
	}
	if err := h.Release(context.Background(), na); err != nil {
		t.Errorf("Release = %v", err)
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
		return parseFlags([]string{"--plugin=evpn.ectobase.dev", "--cells-config=" + path})
	}
	c, err := load("10.2.0.0/16")
	if err != nil || len(c.options.Cells) != 2 || c.options.Cells[1].UID != "u-b" {
		t.Errorf("two cells: %v", err)
	}
	if _, err := load("10.1.4.0/24"); err == nil || !strings.Contains(err.Error(), "overlaps") {
		t.Errorf("overlapping ranges: %v", err)
	}
}
