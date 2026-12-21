//go:build !cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import "testing"

// TestProductionInjectsNoFaults: only the cellfaults build exits after a
// write.
func TestProductionInjectsNoFaults(t *testing.T) {
	if afterWrite != nil {
		t.Fatal("a production build exits after a write")
	}
}
