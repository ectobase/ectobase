// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellfaults

import (
	"fmt"
	"os"
)

// EnvSchedulerExitAfter names the cell scheduler's write after whose 2xx
// its cellfaults build exits 1: "reserve" or "bind" (hostscheduler's
// StepReserve, StepBind).
const EnvSchedulerExitAfter = "ECTOBASE_SCHEDULER_EXIT_AFTER"

// ExitAfter returns the scheduler's AfterWrite hook that calls exit(1)
// once a write of step has been answered 2xx, and lets every other write
// go on; nil for an empty step.
func ExitAfter(step string, steps []string, exit func(int)) (func(string), error) {
	if step == "" {
		return nil, nil
	}
	known := false
	for _, s := range steps {
		known = known || s == step
	}
	if !known {
		return nil, fmt.Errorf("%s=%q: want one of %v", EnvSchedulerExitAfter, step, steps)
	}
	return func(done string) {
		if done == step {
			fmt.Fprintf(os.Stderr, "cellfaults: exiting after the %s write's answer\n", step)
			exit(1)
		}
	}, nil
}
