//go:build !cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/cellserver/boundary"
)

// TestProductionInjectsNoFaults: only the cellfaults build sets hooks.
func TestProductionInjectsNoFaults(t *testing.T) {
	if cellOptions.Hooks != (boundary.Hooks{}) {
		t.Fatalf("a production build injects faults: %+v", cellOptions.Hooks)
	}
}
