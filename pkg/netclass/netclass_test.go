// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestSharedKinds(t *testing.T) {
	if got := SharedKinds([]string{"VF", "TAP"}, nil); !slices.Equal(got, []string{"TAP", "VF"}) {
		t.Errorf("no restriction: %v", got)
	}
	if got := SharedKinds([]string{"VF", "TAP"}, []string{"TAP", "MACVTAP"}); !slices.Equal(got, []string{"TAP"}) {
		t.Errorf("restricted: %v", got)
	}
	if got := SharedKinds(nil, []string{"TAP"}); len(got) != 0 {
		t.Errorf("a plugin with no kinds: %v", got)
	}
}

func TestFit(t *testing.T) {
	routed := Plugin{Name: "routed.test", DeviceKinds: []string{"VF"}}
	plugins := []Plugin{evpn(), routed}
	nic := NIC{Interface: "eth0", Plugin: "evpn.ectobase.dev", Selectors: []string{`plugin.attributes["evpn.ectobase.dev/fabric"].string == "default"`}}
	if p, err := Fit(nic, plugins); err != nil || p.Name != "evpn.ectobase.dev" {
		t.Fatalf("Fit = %v, %v", p.Name, err)
	}
	for name, tc := range map[string]struct {
		nic  NIC
		want string
	}{
		"rule 1: not advertised": {NIC{Interface: "eth1", Plugin: "ovn.test"}, "interface eth1: plugin ovn.test is not offered"},
		"no plugin pinned":       {NIC{Interface: "eth1"}, "interface eth1: the grant names no plugin"},
		"rule 2: false":          {NIC{Interface: "eth0", Plugin: "evpn.ectobase.dev", Selectors: []string{`plugin.name == "x"`}}, `selector plugin.name == "x" is false`},
		"rule 2: runtime error":  {NIC{Interface: "eth0", Plugin: "evpn.ectobase.dev", Selectors: []string{`plugin.attributes["nope"].bool`}}, "no such key"},
		"rule 2: no compile":     {NIC{Interface: "eth0", Plugin: "evpn.ectobase.dev", Selectors: []string{`plugin.name`}}, "does not compile"},
		"rule 3: no kind shared": {NIC{Interface: "eth2", Plugin: "routed.test", DeviceKinds: []string{"TAP"}}, "share no device kind"},
	} {
		_, err := Fit(tc.nic, plugins)
		var misfit *Misfit
		if !errors.As(err, &misfit) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want a *Misfit containing %q", name, err, tc.want)
		}
	}
	if err := FitAll([]NIC{nic, {Interface: "eth1", Plugin: "routed.test"}}, plugins); err != nil {
		t.Errorf("FitAll: %v", err)
	}
	if err := FitAll([]NIC{nic, {Interface: "eth1", Plugin: "ovn.test"}}, plugins); err == nil || !strings.Contains(err.Error(), "eth1") {
		t.Errorf("FitAll names the first NIC that does not fit: %v", err)
	}
}
