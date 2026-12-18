// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The flags the template sets per host and from the cell.
var templateSet = []string{"pool", "host-name", "storage-address", "cell-kubeconfig"}

// The chart renders the binary's flags at their defaults (the required
// ones aside, and those the template fills in per host), and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", chart+"/ci/pool-values.yaml", "--set-json",
		`cell.hosts=[{"name":"host-1","node":"n1","storageAddresses":["10.0.0.1"]}]`)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-computelet-host-1")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, d, "computelet"), parseFlags,
		append(templateSet, "cpu", "memory",
			// ci/pool-values.yaml's endpoints
			"machine-runtime-endpoint", "network-plugin-endpoint", "volume-plugin-endpoint")...)
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "computelet"), templateSet...)
}
