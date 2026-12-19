// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"net/http/httptest"
	"testing"
)

// TestFenceCheck (B7.4b.15 Step 6; design §4.20): /readyz/fence?revision=R
// answers OK iff the replica's revocation watch is healthy and has applied
// R: a credential's retirement is complete once every replica answers OK
// for its revision.
func TestFenceCheck(t *testing.T) {
	b := New(Hooks{})
	check := b.FenceCheck()
	if check.Name() != "fence" {
		t.Fatalf("name %q", check.Name())
	}
	at := func(rev string) error {
		return check.Check(httptest.NewRequest("GET", "/readyz/fence?revision="+rev, nil))
	}
	b.Fence.SetSynced()
	b.Fence.SetRunning(true)
	b.Fence.Advance(100)
	if err := at("100"); err != nil {
		t.Errorf("at 100: %v", err)
	}
	if err := at("101"); err == nil {
		t.Error("101 not applied, but OK")
	}
	if err := at("x"); err == nil {
		t.Error("a revision that is no number")
	}
	if err := check.Check(httptest.NewRequest("GET", "/readyz/fence", nil)); err != nil {
		t.Errorf("no revision, healthy: %v", err)
	}
}
