// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-cell-scheduler is the cell scheduler (cell-controllers
// spec §5.1): the host scheduler and the binding controller, as the cell's
// identity ectobase:cell-scheduler, elected on its Lease
// ectobase-cell-scheduler.ectobase.dev, renewing its progress Lease
// ectobase-cell-scheduler-progress while it progresses.
package main

import (
	"os"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
)

const usage = "usage: ectobase-cell-scheduler --cell-kubeconfig=PATH [--lease-namespace=ectobase-system] [--leader-elect=false] [--progress-stall-bound=2m] [--metrics-bind-address=:8080] [--health-probe-bind-address=:8081]"

func main() {
	cellprocess.Main(name, usage, policy.LeaseScheduler, os.Args[1:], func(mgr ctrl.Manager, f *cellprocess.Flags) error {
		return hostscheduler.Assemble(mgr, hostscheduler.Options{LeaseNamespace: f.LeaseNamespace, StallBound: f.ProgressStallBound})
	})
}
