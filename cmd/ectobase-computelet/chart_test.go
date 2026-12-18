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
	objs := charttest.Render(t, chart, "--set", "computelet.enabled=true",
		"--set", "computelet.flags.pool=p,computelet.flags.cpu=1,computelet.flags.memory=1Gi")
	ds := charttest.Find(t, objs, "DaemonSet", charttest.Release+"-computelet")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, ds, "computelet"), parseFlags,
		"pool", "cpu", "memory", "host-name", "storage-address")
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "computelet"))
}
