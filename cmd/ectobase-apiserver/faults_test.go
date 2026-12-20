//go:build !cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase/internal/cellserver/boundary"
	"github.com/ectobase/ectobase/internal/fence"
)

// TestProductionInjectsNoFaults: only the cellfaults build sets hooks.
func TestProductionInjectsNoFaults(t *testing.T) {
	if cellOptions.Hooks != (boundary.Hooks{}) {
		t.Fatalf("a production build injects faults: %+v", cellOptions.Hooks)
	}
	if central.Hooks != (fence.Hooks{}) {
		t.Fatalf("a production build injects central faults: %+v", central.Hooks)
	}
	if cellOptions.AfterAdmission != nil {
		t.Fatalf("a production build pauses admitted requests: %T", cellOptions.AfterAdmission)
	}
}
