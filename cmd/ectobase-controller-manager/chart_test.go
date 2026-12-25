// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// The chart renders the binary's flags at their defaults, and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-controller-manager")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, d, "controller-manager"), parseFlags, "provider-cas")
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "controllerManager"), "provider-cas")
}
