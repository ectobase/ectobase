// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	"errors"
	"fmt"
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
		// Keys are sized at capability.MaxKeyLength, not MaxValueLength:
		// at 64 characters this was estimated at 120003.
		`plugin.attributes.all(a, plugin.attributes.all(b, a.matches(b)))`: "exceeds the cost limit",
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

// oversized is a plugin beyond the validated bounds (more attributes,
// longer keys), as a Host's status might carry: the estimate cannot see it,
// so only the runtime cost limit stops a selector over it.
func oversized() Plugin {
	p := Plugin{Name: "big.test", DeviceKinds: []string{"TAP"}, Attributes: map[string]capability.Value{}}
	for i := range 2000 {
		p.Attributes[fmt.Sprintf("%04d-%s", i, strings.Repeat("k", 200))] = capability.Value{String: ptr.To("v")}
	}
	return p
}

func TestRuntimeCostLimit(t *testing.T) {
	expr := `plugin.attributes.all(a, plugin.attributes.all(b, a + b != ""))`
	s, err := Compile(expr)
	if err != nil {
		t.Fatalf("Compile: the estimate must accept it: %v", err)
	}
	if ok, err := s.Matches(evpn()); err != nil || !ok {
		t.Fatalf("within bounds: %v, %v", ok, err)
	}
	if ok, err := s.Matches(oversized()); err == nil || !strings.Contains(err.Error(), "cost limit exceeded") {
		t.Fatalf("oversized: %v, %v; want an error containing %q", ok, err, "cost limit exceeded")
	}
	var misfit *Misfit
	if _, err := Fit(NIC{Interface: "eth0", Plugin: "big.test", Selectors: []string{expr}}, []Plugin{oversized()}); !errors.As(err, &misfit) || !strings.Contains(misfit.Reason, "cost limit exceeded") {
		t.Errorf("Fit: %v, want a *Misfit whose reason is the cost limit", err)
	}
}

func TestCompileCachesFailures(t *testing.T) {
	expr := `plugin.name + "cached failure"`
	_, err1 := Compile(expr)
	e, ok := compiled.Load(expr)
	if err1 == nil || !ok {
		t.Fatalf("Compile = %v, cached %v; want a cached error", err1, ok)
	}
	if _, err2 := Compile(expr); err2 != e.(*entry).err {
		t.Errorf("the second Compile returned %v, not the cached error", err2)
	}
}

func TestBadVersionFailsOnlyItsReaders(t *testing.T) {
	p := evpn()
	p.Attributes["evpn.ectobase.dev/version"] = capability.Value{Version: ptr.To("not-semver")}
	for expr, want := range map[string]string{
		`plugin.attributes["evpn.ectobase.dev/fabric"].string == "default"`:                     "",
		`plugin.attributes["evpn.ectobase.dev/version"].version.isGreaterThan(semver("1.0.0"))`: "attribute evpn.ectobase.dev/version",
	} {
		s, err := Compile(expr)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := s.Matches(p)
		if want == "" && (err != nil || !ok) {
			t.Errorf("%s = %v, %v; want true: it does not read the bad version", expr, ok, err)
		}
		if want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s = %v, %v; want an error containing %q", expr, ok, err, want)
		}
	}
}
