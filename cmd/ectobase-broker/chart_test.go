// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The flags the template sets from brokers[], and the leader-election
// namespace it defaults to the release namespace.
var templateSet = []string{"central-kubeconfig", "pools", "leader-election-namespace"}

// The chart renders the binary's flags at their defaults, and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "--set-json", `brokers=[{"name":"pool-a","pools":["pool-a"]}]`)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-broker-pool-a")
	args := charttest.ContainerArgs(t, d, "broker")
	charttest.FlagsAreTheDefaults(t, args, parseFlags, templateSet...)
	// An in-cluster broker elects in the release namespace, not in the
	// cell's ectobase-election, which a pool cluster does not have.
	if want := `--leader-election-namespace=` + charttest.Namespace; !slices.Contains(args, want) {
		t.Errorf("broker args %q lack %s", args, want)
	}
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "broker"), templateSet...)
}
