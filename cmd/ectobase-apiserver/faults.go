//go:build cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"strconv"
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

		StallRevocationsAfter:     envDuration("ECTOBASE_CELL_STALL_REVOCATIONS_AFTER"),
		InterruptRevocationsAfter: envDuration("ECTOBASE_CELL_INTERRUPT_REVOCATIONS_AFTER"),
		InterruptFor:              envDuration("ECTOBASE_CELL_INTERRUPT_FOR"),
		Limits: boundary.Limits{
			LagBound:          envDuration("ECTOBASE_CELL_LAG_BOUND"),
			MaxWaiters:        envInt("ECTOBASE_CELL_MAX_WAITERS"),
			MaxRelists:        envInt("ECTOBASE_CELL_MAX_RELISTS"),
			MaxRelistsPerHost: envInt("ECTOBASE_CELL_MAX_RELISTS_PER_HOST"),
			MaxWatchesPerHost: envInt("ECTOBASE_CELL_MAX_WATCHES_PER_HOST"),
		},
	}
}

func envDuration(key string) time.Duration {
	d, _ := time.ParseDuration(os.Getenv(key))
	return d
}

func envInt(key string) int {
	n, _ := strconv.Atoi(os.Getenv(key))
	return n
}
