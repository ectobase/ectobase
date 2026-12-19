// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The flags the template sets.
var templateSet = []string{"cell-kubeconfig"}

// The chart renders the binary's flags at their defaults, and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", chart+"/ci/pool-values.yaml")
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-cell-controller-manager")
	args := charttest.ContainerArgs(t, d, "cell-controller-manager")
	charttest.FlagsAreTheDefaults(t, args, parseFlags, templateSet...)
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "cellControllerManager"), templateSet...)
}
