// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"reflect"
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

// The chart's poollet.flags are this binary's flags, at its defaults
// (the required ones aside): passing them changes nothing.
func TestChartFlagsAreTheDefaults(t *testing.T) {
	required := []string{"--host-name=h", "--pool=p", "--cpu=1", "--memory=1Gi"}
	args := charttest.Args(t, "../../deploy/helm/ectobase/values.yaml", "poollet")
	if len(args) == 0 {
		t.Fatal("the chart has no poollet.flags")
	}
	want, err := parseFlags(required)
	if err != nil {
		t.Fatal(err)
	}
	got, err := parseFlags(append(args, required...))
	if err != nil {
		t.Fatalf("the chart's flags %v: %v", args, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the chart's flags %v give\n%+v\nwant the defaults\n%+v", args, got, want)
	}
}
