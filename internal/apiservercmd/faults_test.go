//go:build !cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package apiservercmd

import (
	"reflect"
	"testing"
)

// TestProductionInjectsNoFaults: only the cellfaults build sets hooks.
func TestProductionInjectsNoFaults(t *testing.T) {
	if !reflect.ValueOf(cellOptions.Hooks).IsZero() {
		t.Fatalf("a production build injects faults: %+v", cellOptions.Hooks)
	}
	if !reflect.ValueOf(central.Hooks).IsZero() {
		t.Fatalf("a production build injects central faults: %+v", central.Hooks)
	}
	if cellOptions.AfterAdmission != nil {
		t.Fatalf("a production build pauses admitted requests: %T", cellOptions.AfterAdmission)
	}
}
