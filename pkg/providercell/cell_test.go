// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providercell_test

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/pkg/providercell"
)

func TestCheckAddressesOfOneHost(t *testing.T) {
	c := providercell.Cell{Name: "a", UID: "u", HostRanges: []netip.Prefix{netip.MustParsePrefix("10.1.0.0/24")}}
	addresses := slices.Repeat([]string{"10.1.0.7"}, providercell.MaxHostAddresses+1)
	if err := c.CheckAddresses(addresses[1:]); err != nil {
		t.Errorf("as many as a host may have: %v", err)
	}
	if err := c.CheckAddresses(addresses); err == nil || !strings.Contains(err.Error(), "--storage-address") {
		t.Errorf("one more: %v", err)
	}
}

func TestCheckAddresses(t *testing.T) {
	c := providercell.Cell{Name: "a", UID: "u", HostRanges: []netip.Prefix{netip.MustParsePrefix("10.1.0.0/24"), netip.MustParsePrefix("fd00:1::/64")}}
	for _, ok := range [][]string{nil, {"10.1.0.7"}, {"fd00:1::7", "10.1.0.8"}, {"::ffff:10.1.0.7"}} {
		if err := c.CheckAddresses(ok); err != nil {
			t.Errorf("%v: %v", ok, err)
		}
	}
	for _, foreign := range []string{"10.1.1.7", "fd00:2::7", "::ffff:10.1.1.7", "fd00:1::7%eth0", "10.1.0.0/24", "host", ""} {
		if err := c.CheckAddresses([]string{"10.1.0.7", foreign}); err == nil {
			t.Errorf("%q was accepted", foreign)
		}
	}
}
