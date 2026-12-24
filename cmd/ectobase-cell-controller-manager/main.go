// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-cell-controller-manager is the cell controller manager
// (cell-controllers spec §5.1): the lifecycle of delegated Machines (package
// celllifecycle) and the hostwatch (host loss, the forced
// release of a deleted Host's copies, the drain), as the cell's identity
// ectobase:cell-controller-manager, elected on its Lease
// ectobase-cell-controller-manager.ectobase.dev, renewing its progress
// Lease ectobase-cell-controller-manager-progress while it progresses.
package main

import (
	"os"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

const usage = "usage: ectobase-cell-controller-manager --cell-kubeconfig=PATH [--lease-namespace=ectobase-system] [--leader-election-namespace=ectobase-election] [--progress-stall-bound=2m] [--drain-concurrency=1] [--cell-api-qps=50] [--cell-api-burst=100] [--metrics-bind-address=:8080] [--health-probe-bind-address=:8081] [--zap-log-level=info] [--zap-devel] [--zap-encoder=json|console] [--zap-stacktrace-level=error] [--zap-time-encoding=epoch]"

func main() {
	o := &options{}
	cellprocess.Main(name, usage, policy.LeaseControllerManager, clientrate.Controllers, os.Args[1:], o.register, func(mgr ctrl.Manager, f *cellprocess.Flags, identity string) error {
		return hostwatch.Assemble(mgr, hostwatch.Options{LeaseNamespace: f.LeaseNamespace, StallBound: f.ProgressStallBound, Holder: identity,
			DrainConcurrency: o.DrainConcurrency})
	})
}
