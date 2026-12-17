// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"github.com/ectobase/ectobase/eri/capability"
)

func evpn() Plugin {
	return Plugin{Name: "evpn.ectobase.dev", DeviceKinds: []string{"TAP"}, Attributes: map[string]capability.Value{
		"evpn.ectobase.dev/fabric":  {String: ptr.To("default")},
		"evpn.ectobase.dev/mtu":     {Int: ptr.To(int64(9000))},
		"evpn.ectobase.dev/ipv6":    {Bool: ptr.To(true)},
		"evpn.ectobase.dev/version": {Version: ptr.To("1.2.3")},
	}}
}

func TestSelectorsEvaluateTyped(t *testing.T) {
	for _, tc := range []struct {
		expr string
		want bool
		err  string
	}{
		{expr: `plugin.attributes["evpn.ectobase.dev/fabric"].string == "default"`, want: true},
		{expr: `plugin.attributes["evpn.ectobase.dev/fabric"].string == "other"`, want: false},
		{expr: `plugin.name == "evpn.ectobase.dev"`, want: true},
		{expr: `plugin.attributes["evpn.ectobase.dev/mtu"].int >= 9000`, want: true},
		{expr: `plugin.attributes["evpn.ectobase.dev/ipv6"].bool`, want: true},
		{expr: `plugin.attributes["evpn.ectobase.dev/version"].version.isGreaterThan(semver("1.0.0"))`, want: true},
		{expr: `"evpn.ectobase.dev/fabric" in plugin.attributes`, want: true},
		{expr: `has(plugin.attributes["evpn.ectobase.dev/mtu"].string)`, want: false},
		{expr: `plugin.attributes["missing"].string == "x"`, err: "no such key"},
		{expr: `plugin.attributes["evpn.ectobase.dev/mtu"].string == "x"`, err: "no such key"},
	} {
		s, err := Compile(tc.expr)
		if err != nil {
			t.Fatalf("Compile(%s): %v", tc.expr, err)
		}
		got, err := s.Matches(evpn())
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: %v, %v; want an error containing %q", tc.expr, got, err, tc.err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("%s = %v, %v; want %v", tc.expr, got, err, tc.want)
		}
	}
}

func TestCompileRejects(t *testing.T) {
	for expr, want := range map[string]string{
		`plugin.name`:                    "must evaluate to bool, not string",
		`plugin.attributes["a"].version`: "must evaluate to bool, not dyn",
		`plugin.nope == 1`:               "undefined field 'nope'",
		`1 +`:                            "Syntax error",
		`plugin.attributes.all(a, plugin.attributes.all(b, plugin.attributes.all(c, plugin.attributes.all(d, a + b + c + d != ""))))`: "exceeds the cost limit",
	} {
		if _, err := Compile(expr); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Compile(%s) = %v, want an error containing %q", expr, err, want)
		}
	}
}

func TestCompileCaches(t *testing.T) {
	a, err := Compile(`plugin.name == "x"`)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Compile(`plugin.name == "x"`)
	if a != b {
		t.Error("compiling one expression twice gives two programs")
	}
}
