// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"reflect"
	"testing"

	"github.com/ectobase/ectobase/internal/charttest"
)

// The chart's controllerManager.flags are this binary's flags, at its
// defaults: passing them changes nothing.
func TestChartFlagsAreTheDefaults(t *testing.T) {
	args := charttest.Args(t, "../../deploy/helm/ectobase/values.yaml", "controllerManager")
	if len(args) == 0 {
		t.Fatal("the chart has no controllerManager.flags")
	}
	want, err := parseFlags(nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := parseFlags(args)
	if err != nil {
		t.Fatalf("the chart's flags %v: %v", args, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the chart's flags %v give\n%+v\nwant the defaults\n%+v", args, got, want)
	}
}
