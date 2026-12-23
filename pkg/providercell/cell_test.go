// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providercell_test

import (
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase/pkg/providercell"
)

func write(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cells.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoad(t *testing.T) {
	path := write(t, `
cells:
- name: a
  uid: u-a
  kubeconfig: a/kubeconfig
  hostRanges: [10.1.0.0/24, "fd00:1::/64"]
- name: b
  uid: u-b
  kubeconfig: /etc/b
  hostRanges: [10.2.0.0/24]
`)
	cells, err := providercell.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cells) != 2 || cells[0].UID != "u-a" || cells[0].Kubeconfig != filepath.Join(filepath.Dir(path), "a/kubeconfig") || cells[1].Kubeconfig != "/etc/b" ||
		cells[0].HostRanges[1] != netip.MustParsePrefix("fd00:1::/64") {
		t.Errorf("cells: %+v", cells)
	}
	if _, err := cells[0].RESTConfig(); err == nil {
		t.Error("a connection without its kubeconfig")
	}
}

func TestLoadRefuses(t *testing.T) {
	const a = "{name: a, uid: u-a, kubeconfig: a, hostRanges: [10.1.0.0/16]}"
	for why, content := range map[string]string{
		"unknown field":  "cells: [{name: a, uid: u, kubeconfig: a, hostRanges: [10.1.0.0/24], cellUID: x}]",
		"has no UID":     "cells: [{name: a, kubeconfig: a, hostRanges: [10.1.0.0/24]}]",
		"has no name":    "cells: [{uid: a, kubeconfig: a, hostRanges: [10.1.0.0/24]}]",
		"a kubeconfig":   "cells: [{name: a, uid: u, hostRanges: [10.1.0.0/24]}]",
		"no host ranges": "cells: [{name: a, uid: u, kubeconfig: a}]",
		"ParsePrefix":    "cells: [{name: a, uid: u, kubeconfig: a, hostRanges: [10.1.0.1]}]",
		"is not valid":   `cells: [{name: a, uid: u, kubeconfig: a, hostRanges: ["::ffff:10.1.0.0/120"]}]`,
		"loopback":       "cells: [{name: a, uid: u, kubeconfig: a, hostRanges: [127.0.0.0/8]}]",
		"write it as":    "cells: [{name: a, uid: u, kubeconfig: a, hostRanges: [10.1.0.1/24]}]",
		"same cell":      "cells: [{name: a, uid: u, kubeconfig: a, hostRanges: [10.1.0.0/24, 10.1.0.1/32]}]",
		"overlaps":       "cells: [" + a + ", {name: b, uid: u-b, kubeconfig: b, hostRanges: [10.2.0.0/24, 10.1.7.0/24]}]",
		"same name":      "cells: [" + a + ", {name: b, uid: u-a, kubeconfig: b, hostRanges: [10.2.0.0/24]}]",
	} {
		if _, err := providercell.Load(write(t, content)); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%s: %v", why, err)
		}
	}
}

func TestCheckAddressesOfOneHost(t *testing.T) {
	c := providercell.Cell{Name: "a", UID: "u", Config: &rest.Config{}, HostRanges: []netip.Prefix{netip.MustParsePrefix("10.1.0.0/24")}}
	addresses := slices.Repeat([]string{"10.1.0.7"}, providercell.MaxHostAddresses+1)
	if err := c.CheckAddresses(addresses[1:]); err != nil {
		t.Errorf("as many as a host may have: %v", err)
	}
	if err := c.CheckAddresses(addresses); err == nil || !strings.Contains(err.Error(), "--storage-address") {
		t.Errorf("one more: %v", err)
	}
}

func TestCheckAddresses(t *testing.T) {
	c := providercell.Cell{Name: "a", UID: "u", Config: &rest.Config{}, HostRanges: []netip.Prefix{netip.MustParsePrefix("10.1.0.0/24"), netip.MustParsePrefix("fd00:1::/64")}}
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
