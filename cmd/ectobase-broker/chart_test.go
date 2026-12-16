// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The flags the template sets from brokers[].
var templateSet = []string{"central-kubeconfig", "pools"}

// The chart renders the binary's flags at their defaults, and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "--set-json", `brokers=[{"name":"pool-a","pools":["pool-a"]}]`)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-broker-pool-a")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, d, "broker"), parseFlags, templateSet...)
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "broker"), templateSet...)
}
