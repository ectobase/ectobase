// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The flags the template sets from brokers[] and the cell.
var templateSet = []string{"central-kubeconfig", "cell", "pool", "cell-kubeconfig"}

// The chart renders the binary's flags at their defaults, and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", chart+"/ci/pool-values.yaml")
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-broker-pool-a")
	args := charttest.ContainerArgs(t, d, "broker")
	charttest.FlagsAreTheDefaults(t, args, parseFlags, templateSet...)
	// The broker elects in its cell's ectobase-election, the binary's
	// default: the chart sets no other namespace.
	for _, a := range args {
		if strings.HasPrefix(a, "--leader-election-namespace=") && a != "--leader-election-namespace=ectobase-election" {
			t.Errorf("broker args set %s", a)
		}
	}
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "broker"), templateSet...)
}
