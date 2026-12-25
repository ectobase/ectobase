// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"reflect"
	"testing"

	"github.com/ectobase/ectobase/pkg/sim"
)

func TestExternal(t *testing.T) {
	for value, want := range map[string]sim.Network{
		"network/a.example,simulated-host-plugin,capability=a.example/x=y": {Plugin: "a.example", SimulatedHostPlugin: true, Capabilities: map[string]string{"a.example/x": "y"}},
		"network/a.example": {Plugin: "a.example"},
		"network/a.example,simulated-host-plugin,service-account=a": {Plugin: "a.example", ServiceAccount: "a", SimulatedHostPlugin: true},
	} {
		if got, err := network(value); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %+v, %v, want %+v", value, got, err, want)
		}
	}
	for _, value := range []string{"a.example", "storage/a.example", "network/a.example,plugin"} {
		if got, err := network(value); err == nil {
			t.Errorf("%s: %+v, want an error", value, got)
		}
	}
}
