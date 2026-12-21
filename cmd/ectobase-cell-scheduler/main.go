// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-cell-scheduler is the cell scheduler (cell-controllers
// spec §5.1): the host scheduler and the binding controller, as the cell's
// identity ectobase:cell-scheduler, elected on its Lease
// ectobase-cell-scheduler.ectobase.dev, renewing its progress Lease
// ectobase-cell-scheduler-progress while it progresses. Its subcommand
// restore-quarantine establishes the restore barrier after a restore of the
// cell's etcd (hack/cell-restore-quarantine.sh).
package main

import (
	"fmt"
	"os"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/hostscheduler"
)

// afterWrite is the scheduler's crash hook; only the cellfaults build sets
// it (faults.go).
var afterWrite func(step string)

const usage = "usage: ectobase-cell-scheduler --cell-kubeconfig=PATH [--allocation-sweep-period=10m] [--max-clock-skew=2s] [--lease-namespace=ectobase-system] [--leader-election-namespace=ectobase-election] [--progress-stall-bound=2m] [--cell-api-qps=100] [--cell-api-burst=200] [--metrics-bind-address=:8080] [--health-probe-bind-address=:8081] [--zap-log-level=info] [--zap-devel] [--zap-encoder=json|console] [--zap-stacktrace-level=error] [--zap-time-encoding=epoch]"

func main() {
	if len(os.Args) > 1 && os.Args[1] == restoreCommand {
		if err := restore(ctrl.SetupSignalHandler(), os.Args[2:], os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	o := &options{}
	cellprocess.Main(name, usage, policy.LeaseScheduler, clientrate.Scheduler, os.Args[1:], o.register, func(mgr ctrl.Manager, f *cellprocess.Flags, identity string) error {
		return hostscheduler.Assemble(mgr, hostscheduler.Options{LeaseNamespace: f.LeaseNamespace, StallBound: f.ProgressStallBound, Holder: identity,
			SweepPeriod: o.SweepPeriod, MaxClockSkew: o.MaxClockSkew, AfterWrite: afterWrite})
	})
}
