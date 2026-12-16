// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The chart renders the binary's flags at their defaults (the required
// ones aside, and those the template fills in per node), and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "--set", "poollet.enabled=true",
		"--set", "poollet.flags.pool=p,poollet.flags.cpu=1,poollet.flags.memory=1Gi")
	ds := charttest.Find(t, objs, "DaemonSet", charttest.Release+"-poollet")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, ds, "poollet"), parseFlags,
		"pool", "cpu", "memory", "host-name", "storage-address")
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "poollet"))
}
