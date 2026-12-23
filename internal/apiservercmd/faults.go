//go:build cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package apiservercmd

import (
	"os"
	"strconv"
	"time"

	"github.com/ectobase/ectobase/internal/cellfaults"
	"github.com/ectobase/ectobase/internal/cellserver/boundary"
	"github.com/ectobase/ectobase/internal/fence"
)

// The cellfaults build is the process-level test binary of the cell
// (internal/testenv: StartCell(WithFaults(...))) and of central's cell
// boundary (testenv.WithCentralFaults): it injects the faults their specs
// ask to be tested (cell-apiserver spec §8.2, cell-controllers spec §12). A production build never has this tag.
func init() {
	cellOptions.Hooks = boundary.Hooks{
		Hooks: fence.Hooks{
			SyncDelay:       envDuration("ECTOBASE_CELL_SYNC_DELAY"),
			RevocationDelay: envDuration("ECTOBASE_CELL_REVOCATION_DELAY"),

			StallRevocationsAfter:     envDuration("ECTOBASE_CELL_STALL_REVOCATIONS_AFTER"),
			InterruptRevocationsAfter: envDuration("ECTOBASE_CELL_INTERRUPT_REVOCATIONS_AFTER"),
			InterruptFor:              envDuration("ECTOBASE_CELL_INTERRUPT_FOR"),
			Limits: fence.Limits{
				LagBound:          envDuration("ECTOBASE_CELL_LAG_BOUND"),
				MaxWaiters:        envInt("ECTOBASE_CELL_MAX_WAITERS"),
				MaxRelists:        envInt("ECTOBASE_CELL_MAX_RELISTS"),
				MaxRelistsPerHost: envInt("ECTOBASE_CELL_MAX_RELISTS_PER_HOST"),
				MaxWatchesPerHost: envInt("ECTOBASE_CELL_MAX_WATCHES_PER_HOST"),
			},
			// One source of this replica's revocation watch held
			// (cellfaults.ArmFollowerHold; design §7 #36).
			HoldSource: cellfaults.HoldFollower(os.Getenv(cellfaults.EnvFaultsDir), 0),
		},
		FailOwnerReads:     os.Getenv("ECTOBASE_CELL_FAIL_OWNER_READS"),
		FailAdmissionReads: os.Getenv("ECTOBASE_CELL_FAIL_ADMISSION_READS"),
	}
	// The admission pause hook (cell allocation and fencing design §7,
	// Mechanisms): the last plugin of the cell's chain.
	pause, err := cellfaults.PauseFromEnv()
	if err != nil {
		panic(err)
	}
	if pause != nil {
		cellOptions.AfterAdmission = pause
	}
	// Central's cell boundary (cell-controllers spec §12; test/centralcell):
	// a replica whose fence lags, stalls or is interrupted.
	central.Hooks = fence.Hooks{
		SyncDelay:                 envDuration("ECTOBASE_CENTRAL_SYNC_DELAY"),
		RevocationDelay:           envDuration("ECTOBASE_CENTRAL_REVOCATION_DELAY"),
		StallRevocationsAfter:     envDuration("ECTOBASE_CENTRAL_STALL_REVOCATIONS_AFTER"),
		InterruptRevocationsAfter: envDuration("ECTOBASE_CENTRAL_INTERRUPT_REVOCATIONS_AFTER"),
		InterruptFor:              envDuration("ECTOBASE_CENTRAL_INTERRUPT_FOR"),
		Limits:                    fence.Limits{LagBound: envDuration("ECTOBASE_CENTRAL_LAG_BOUND")},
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
