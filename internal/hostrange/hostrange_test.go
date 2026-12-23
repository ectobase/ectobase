// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostrange_test

import (
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/internal/hostrange"
)

func TestParse(t *testing.T) {
	for _, s := range []string{"10.1.0.0/24", "10.1.0.7/32", "fd00:1::/64", "2001:db8::7/128", "192.168.0.0/16"} {
		if p, err := hostrange.Parse(s); err != nil || p.String() != s {
			t.Errorf("%s: %v, %v", s, p, err)
		}
	}
	for s, why := range map[string]string{
		"":                    "ParsePrefix",
		"10.1.0.7":            "ParsePrefix",
		"10.1.0.0/33":         "ParsePrefix",
		"fd00:1::1%eth0/128":  "ParsePrefix",
		"10.1.0.7/24":         "write it as 10.1.0.0/24",
		"fd00:1:0:0::/64":     "write it as fd00:1::/64",
		"FD00:1::/64":         "write it as fd00:1::/64",
		"::ffff:10.1.0.0/120": "is not valid",
		"127.0.0.0/8":         "loopback",
		"127.0.0.1/32":        "loopback",
		"::1/128":             "loopback",
		"169.254.7.0/24":      "link-local",
		"fe80::/64":           "link-local",
		"224.0.0.0/24":        "multicast",
		"ff02::/16":           "multicast",
		"0.0.0.0/32":          "unspecified",
		"::/128":              "unspecified",
		"0.0.0.0/0":           "unspecified",
		"::/0":                "unspecified",
		"64.0.0.0/2":          "loopback",
		"fe00::/7":            "link-local",
	} {
		if _, err := hostrange.Parse(s); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%q: %v, want %s", s, err, why)
		}
	}
}

func TestCheckAll(t *testing.T) {
	ps := func(ss ...string) (out []netip.Prefix) {
		for _, s := range ss {
			out = append(out, netip.MustParsePrefix(s))
		}
		return out
	}
	if err := hostrange.CheckAll(ps("10.1.0.0/24", "10.1.1.0/24", "fd00:1::/64")); err != nil {
		t.Error(err)
	}
	for _, same := range [][]netip.Prefix{ps("10.1.0.0/24", "10.1.0.0/24"), ps("10.1.0.0/24", "10.1.0.7/32"), ps("fd00:1::7/128", "fd00:1::/64")} {
		if err := hostrange.CheckAll(same); err == nil || !strings.Contains(err.Error(), "overlaps") {
			t.Errorf("%v: %v", same, err)
		}
	}
	var many []netip.Prefix
	for i := range hostrange.Max + 1 {
		many = append(many, netip.MustParsePrefix(fmt.Sprintf("10.1.%d.0/24", i)))
	}
	if err := hostrange.CheckAll(many[:hostrange.Max]); err != nil {
		t.Error(err)
	}
	if err := hostrange.CheckAll(many); err == nil {
		t.Errorf("%d ranges were accepted", len(many))
	}
}

func TestContains(t *testing.T) {
	ranges := hostrange.ParseStored([]string{"10.1.0.0/24", "not a range", "fd00:1::/64"})
	if len(ranges) != 2 {
		t.Fatalf("read %v", ranges)
	}
	for _, in := range []string{"10.1.0.7", "::ffff:10.1.0.7", "fd00:1::7"} {
		if !hostrange.Contains(ranges, netip.MustParseAddr(in)) {
			t.Errorf("%s is not in %v", in, ranges)
		}
	}
	for _, out := range []string{"10.1.1.7", "fd00:2::7", "fd00:1::7%eth0", "::ffff:10.1.1.7"} {
		if hostrange.Contains(ranges, netip.MustParseAddr(out)) {
			t.Errorf("%s is in %v", out, ranges)
		}
	}
}
