// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The flags the template sets from the cell.
var templateSet = []string{"bootstrap-kubeconfig", "service-account", "token-file", "lifetime"}

// The chart renders the binary's flags at their defaults, and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", chart+"/ci/cell-values.yaml")
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-broker")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, d, "credential-agent"), parseFlags, templateSet...)
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "credentialAgent"), templateSet...)
}
