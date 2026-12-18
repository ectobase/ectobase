//go:build cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"time"

	"github.com/ectobase/ectobase/internal/cellserver/boundary"
)

// The cellfaults build is the cell's process-level test binary
// (internal/testenv: StartCell(WithFaults(...))): it injects the faults
// spec §8.2 asks to be tested. A production build never has this tag.
func init() {
	cellOptions.Hooks = boundary.Hooks{
		SyncDelay:       envDuration("ECTOBASE_CELL_SYNC_DELAY"),
		RevocationDelay: envDuration("ECTOBASE_CELL_REVOCATION_DELAY"),
		FailOwnerReads:  os.Getenv("ECTOBASE_CELL_FAIL_OWNER_READS"),
	}
}

func envDuration(key string) time.Duration {
	d, _ := time.ParseDuration(os.Getenv(key))
	return d
}
