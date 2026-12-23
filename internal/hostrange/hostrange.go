// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hostrange holds the rules for a cell's host ranges, the prefixes
// that the storage-network addresses of its hosts are in (M5 contracts, 12.1).
// Central's ComputeCells and a provider's cells file obey the same ones, so a
// range that one of them accepts means the same addresses to the other.
package hostrange

import (
	"errors"
	"fmt"
	"net/netip"
)

// Max is how many ranges a cell may have. Every address is held against every
// range of every cell, and more than a few mean that single hosts were listed.
const Max = 64

// special are the addresses at which no host reaches storage, and the form in
// which an IPv4 address hides as an IPv6 one.
var special = []struct {
	what   string
	prefix netip.Prefix
}{
	{"unspecified", netip.MustParsePrefix("0.0.0.0/32")},
	{"unspecified", netip.MustParsePrefix("::/128")},
	{"loopback", netip.MustParsePrefix("127.0.0.0/8")},
	{"loopback", netip.MustParsePrefix("::1/128")},
	{"link-local", netip.MustParsePrefix("169.254.0.0/16")},
	{"link-local", netip.MustParsePrefix("fe80::/10")},
	{"multicast", netip.MustParsePrefix("224.0.0.0/4")},
	{"multicast", netip.MustParsePrefix("ff00::/8")},
	{"IPv4-mapped", netip.PrefixFrom(netip.MustParseAddr("::ffff:0:0"), 96)},
}

// Parse reads one range, which has to be written in its canonical form: two
// spellings of one range would look like two ranges.
func Parse(s string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(s)
	if err != nil {
		return netip.Prefix{}, err
	}
	if err := Check(p); err != nil {
		return netip.Prefix{}, err
	}
	if p.String() != s {
		return netip.Prefix{}, fmt.Errorf("host range %s is not valid: write it as %s", s, p)
	}
	return p, nil
}

// Check refuses a range with address bits beyond its length, and one that
// holds an address no host has.
func Check(p netip.Prefix) error {
	if !p.IsValid() {
		return errors.New("host range is not valid")
	}
	for _, s := range special {
		if p.Overlaps(s.prefix) {
			return fmt.Errorf("host range %s is not valid: it holds %s addresses (%s)", p, s.what, s.prefix)
		}
	}
	if p != p.Masked() {
		return fmt.Errorf("host range %s is not valid: write it as %s", p, p.Masked())
	}
	return nil
}

// CheckAll checks every range of a cell, how many there are, and that none
// overlaps another.
func CheckAll(ranges []netip.Prefix) error {
	var errs []error
	if len(ranges) > Max {
		errs = append(errs, fmt.Errorf("%d host ranges, at most %d are allowed", len(ranges), Max))
	}
	for i, p := range ranges {
		if err := Check(p); err != nil {
			errs = append(errs, err)
		}
		if _, o, ok := Overlap(ranges[i:i+1], ranges[:i]); ok {
			errs = append(errs, fmt.Errorf("host range %s overlaps %s of the same cell", p, o))
		}
	}
	return errors.Join(errs...)
}

// ParseStored reads ranges that were admitted. It leaves out what cannot be
// read: no address is in it.
func ParseStored(ranges []string) []netip.Prefix {
	var out []netip.Prefix
	for _, s := range ranges {
		if p, err := Parse(s); err == nil {
			out = append(out, p)
		}
	}
	return out
}

// Overlap returns the first range of a that shares an address with one of b,
// and that one.
func Overlap(a, b []netip.Prefix) (of, with netip.Prefix, found bool) {
	for _, p := range a {
		for _, o := range b {
			if p.Overlaps(o) {
				return p, o, true
			}
		}
	}
	return netip.Prefix{}, netip.Prefix{}, false
}

// Contains reports whether a is in one of ranges. An address with a zone is in
// none. An IPv4 address in its IPv6 form is the IPv4 address.
func Contains(ranges []netip.Prefix, a netip.Addr) bool {
	a = a.Unmap()
	for _, p := range ranges {
		if p.Contains(a) {
			return true
		}
	}
	return false
}
