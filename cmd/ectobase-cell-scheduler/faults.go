//go:build cellfaults

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"

	"github.com/ectobase/ectobase/internal/cellfaults"
	"github.com/ectobase/ectobase/internal/hostscheduler"
)

// The cellfaults build is the scheduler's process-level test binary: it
// exits 1 right after the write ECTOBASE_SCHEDULER_EXIT_AFTER names was
// answered 2xx (cell allocation and fencing design §7, Mechanisms, the
// scheduler crash hook). A production build never has this tag.
func init() {
	hook, err := cellfaults.ExitAfter(os.Getenv(cellfaults.EnvSchedulerExitAfter),
		[]string{hostscheduler.StepReserve, hostscheduler.StepBind}, os.Exit)
	if err != nil {
		panic(err)
	}
	afterWrite = hook
}
