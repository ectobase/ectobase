// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"os"
	"testing"
)

// TestHolderIdentity: the provider Lease names the replica that renews it,
// its pod when POD_NAME is set, else its hostname.
func TestHolderIdentity(t *testing.T) {
	t.Setenv("POD_NAME", "evpn-networkprovider-7d9f-x2")
	if got := holderIdentity(); got != "evpn-networkprovider-7d9f-x2" {
		t.Errorf("with POD_NAME: %q", got)
	}
	t.Setenv("POD_NAME", "")
	host, err := os.Hostname()
	if err != nil {
		t.Skip(err)
	}
	if got := holderIdentity(); got != host {
		t.Errorf("without POD_NAME: %q, want the hostname %q", got, host)
	}
}
