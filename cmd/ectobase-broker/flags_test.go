// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--pools=pool-a, pool-b,"})
	if err != nil {
		t.Fatal(err)
	}
	if c.centralKubeconfig != "/etc/central" || c.pools.Len() != 2 || !c.pools.HasAll("pool-a", "pool-b") {
		t.Errorf("central %q pools %v", c.centralKubeconfig, c.pools)
	}
	if c.leaseNamespace != runtimev1alpha1.DefaultHostLeaseNamespace {
		t.Errorf("lease namespace = %q", c.leaseNamespace)
	}
	// Two brokers of one pool cluster would each bind instances to the same
	// host's last room: only the leader may run.
	if !c.leaderElect {
		t.Error("leader election is off by default")
	}
}

func TestParseFlagsLeaderElectionCanBeTurnedOff(t *testing.T) {
	c, err := parseFlags([]string{"--central-kubeconfig=/etc/central", "--pools=pool-a", "--leader-elect=false"})
	if err != nil {
		t.Fatal(err)
	}
	if c.leaderElect {
		t.Error("--leader-elect=false left leader election on")
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for name, args := range map[string][]string{
		"no central kubeconfig": {"--pools=pool-a"},
		"no pools":              {"--central-kubeconfig=/etc/central", "--pools= ,"},
		"unknown flag":          {"--central-kubeconfig=/etc/central", "--pools=pool-a", "--bogus"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("%s: parseFlags accepted %v", name, args)
		}
	}
}
