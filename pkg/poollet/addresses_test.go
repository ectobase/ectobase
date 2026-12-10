// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"net"
	"slices"
	"testing"
)

func TestGlobalUnicastAddresses(t *testing.T) {
	cidr := func(s string) net.Addr {
		ip, n, err := net.ParseCIDR(s)
		if err != nil {
			t.Fatal(err)
		}
		n.IP = ip
		return n
	}
	addrs := []net.Addr{
		cidr("127.0.0.1/8"),                       // loopback
		cidr("::1/128"),                           // loopback
		cidr("169.254.10.1/16"),                   // link-local
		cidr("fe80::1/64"),                        // link-local
		cidr("10.0.0.7/24"),                       // storage network
		cidr("192.168.1.5/24"),                    // another network of a multi-homed host
		cidr("fd00:10::7/64"),                     // storage network, IPv6
		cidr("2001:db8::7/64"),                    // global
		&net.IPAddr{IP: net.ParseIP("10.0.0.7")},  // the same address twice
		cidr("0.0.0.0/0"),                         // unspecified
		&net.IPAddr{IP: net.ParseIP("224.0.0.1")}, // multicast
		cidr("::ffff:10.0.0.8/128"),               // IPv4-mapped
	}
	want := []string{"10.0.0.7", "10.0.0.8", "192.168.1.5", "2001:db8::7", "fd00:10::7"}
	if got := globalUnicastAddresses(addrs); !slices.Equal(got, want) {
		t.Fatalf("globalUnicastAddresses = %v, want %v", got, want)
	}
	if got := globalUnicastAddresses(addrs[:4]); got != nil {
		t.Fatalf("globalUnicastAddresses of loopback and link-local only = %v, want none", got)
	}
}

func TestHeartbeatReportsTheConfiguredStorageAddresses(t *testing.T) {
	h := &heartbeat{opts: Options{StorageAddresses: []string{"10.0.0.1", "fd00::/64"}}, detect: func() ([]net.Addr, error) {
		t.Fatal("configured addresses are not auto-detected")
		return nil, nil
	}}
	if got, err := h.storageAddresses(); err != nil || !slices.Equal(got, []string{"10.0.0.1", "fd00::/64"}) {
		t.Fatalf("storageAddresses = %v, want the configured ones", got)
	}
}

func TestHeartbeatDetectsAddressesAndKeepsTheLastOnAnError(t *testing.T) {
	ip := func(s string) net.Addr { return &net.IPNet{IP: net.ParseIP(s), Mask: net.CIDRMask(24, 32)} }
	var (
		addrs     []net.Addr
		detectErr error
	)
	h := &heartbeat{detect: func() ([]net.Addr, error) { return addrs, detectErr }}
	addrs = []net.Addr{ip("127.0.0.1"), ip("10.0.0.2")}
	if got, err := h.storageAddresses(); err != nil || !slices.Equal(got, []string{"10.0.0.2"}) {
		t.Fatalf("storageAddresses = %v, want the detected global unicast ones", got)
	}
	addrs, detectErr = nil, net.UnknownNetworkError("listing failed")
	if got, err := h.storageAddresses(); err == nil || !slices.Equal(got, []string{"10.0.0.2"}) {
		t.Fatalf("storageAddresses after a failed detection = %v, %v, want the last detected and the error", got, err)
	}
	addrs, detectErr = []net.Addr{ip("10.0.0.3")}, nil
	if got, err := h.storageAddresses(); err != nil || !slices.Equal(got, []string{"10.0.0.3"}) {
		t.Fatalf("storageAddresses = %v, want a change followed", got)
	}
}
