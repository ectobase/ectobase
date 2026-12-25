// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

// newCell returns a manager that serves cell: the grants and Fences of its own
// executions, and the pool's reports on its hosts. Its backend is a
// cellconn.Conn, so nothing the cell writes becomes a call of central's or of
// another cell's.
func newCell(ctx context.Context, opts Options, cell providercell.Cell, eps *endpoints) (manager.Manager, error) {
	cfg := opts.Cells.RESTConfig(cell)
	if err := cellconn.Connect(ctx, cfg, cell); err != nil {
		return nil, err
	}
	electionID := opts.electionID()
	if opts.DisableLeaderElection {
		electionID = ""
	}
	o, err := cellconn.ManagerOptions(cfg, cell.Name, electionID, map[client.Object]cache.ByObject{
		// The one list the cell allows.
		&runtimev1alpha1.VolumeAttachment{}: {Label: labels.SelectorFromSet(labels.Set{storagev1alpha1.LabelVolumePool: opts.Pool})},
	})
	if err != nil {
		return nil, err
	}
	mgr, err := ctrl.NewManager(cfg, o)
	if err != nil {
		return nil, fmt.Errorf("creating the manager: %w", err)
	}
	backend, grants, fences := opts.cellReconcilers(mgr, cell, eps)
	if err := grants.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the grant reconciler: %w", err)
	}
	if err := fences.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the fence reconciler: %w", err)
	}
	lease := &providerreport.Lease{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(),
		Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: runtimev1alpha1.VolumeProviderLeaseName(opts.Pool)}
	if err := mgr.Add(lease); err != nil {
		return nil, fmt.Errorf("adding the provider Lease: %w", err)
	}
	if err := (&providerreport.Reporter{
		Client: mgr.GetClient(), Kind: runtimev1alpha1.ProviderVolumePool, Name: opts.Pool,
		// The copies in a cell carry no provider label.
		Selector: labels.Everything(), Held: lease.Held, Refuse: cell.CheckAddresses,
		Assess: func(ctx context.Context, hosts []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			resp, err := backend.AssessHosts(ctx, &volumeruntimev1alpha1.AssessHostsRequest{Hosts: hosts})
			return resp.GetHosts(), err
		},
		Advance: lease.Advance, Resync: opts.ResyncInterval, CallTimeout: opts.CallTimeout,
	}).SetupWithManager(mgr, "volumeprovider-reports"); err != nil {
		return nil, fmt.Errorf("setting up the host reports: %w", err)
	}
	return mgr, nil
}

// cellReconcilers makes the reconcilers of cell's grants and Fences, and the backend as
// they reach it.
func (o *Options) cellReconcilers(mgr apis, cell providercell.Cell, eps *endpoints) (volumeruntimev1alpha1.VolumeRuntimeClient, *grantReconciler, *fenceReconciler) {
	backend := volumeruntimev1alpha1.NewVolumeRuntimeClient(
		cellconn.Conn(cell, o.VolumeRuntime, func() bool { return eps.load().delegates() }))
	return backend, o.grantReconciler(mgr, true, eps, backend), o.fenceReconciler(mgr, true, eps, backend)
}

// CellReconcilers returns the reconcilers that newCell runs for a cell, with opts, for a
// test of the cell that drives them by hand. The endpoint is checked once, here.
func CellReconcilers(ctx context.Context, opts Options, by cellconn.ByHand) (grants, fences reconcile.Reconciler, err error) {
	if err := opts.complete(); err != nil {
		return nil, nil, err
	}
	info, err := CheckEndpoint(ctx, opts.VolumeRuntime)
	if err != nil {
		return nil, nil, fmt.Errorf("the VolumeRuntime endpoint: %w", err)
	}
	eps := &endpoints{}
	eps.record(true, info.Capabilities())
	_, grants, fences = opts.cellReconcilers(by, by.Cell, eps)
	return grants, fences, nil
}

// cellEndpoint checks the backend's endpoint for the cells' side, which
// central's pool reporter cannot do for it: that one runs while central is
// there.
type cellEndpoint struct {
	endpoints
	conn              grpc.ClientConnInterface
	interval, timeout time.Duration
}

// run checks the endpoint until ctx is done.
func (e *cellEndpoint) run(ctx context.Context) {
	for {
		cctx, cancel := context.WithTimeout(ctx, e.timeout)
		info, err := CheckEndpoint(cctx, e.conn)
		cancel()
		wait := e.interval
		if err != nil {
			wait = min(endpointsRetry, e.interval)
			if e.Ready() {
				ctrl.Log.WithName("volumeprovider-cells").Info("the VolumeRuntime endpoint is not usable", "reason", err.Error())
			}
		}
		e.record(err == nil, info.Capabilities())
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
