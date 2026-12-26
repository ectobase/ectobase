// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

// newCell returns a manager that serves cell: the grants and Fences of its own
// executions, and the plugin's reports on its hosts. Its backend is a
// cellconn.Conn, so nothing the cell writes becomes a call of central's or of
// another cell's.
func newCell(ctx context.Context, opts Options, cell providercell.Cell, eps *endpoint) (manager.Manager, error) {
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
		&runtimev1alpha1.NetworkAttachment{}: {Label: labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelProvider: opts.Plugin})},
	})
	if err != nil {
		return nil, err
	}
	mgr, err := ctrl.NewManager(cfg, o)
	if err != nil {
		return nil, fmt.Errorf("creating the manager: %w", err)
	}
	backend := networkruntimev1alpha1.NewNetworkRuntimeClient(cellconn.Conn(cell, opts.NetworkRuntime, eps.delegates))
	if err := (&grantReconciler{
		Client: mgr.GetClient(), reader: mgr.GetAPIReader(), inCell: true, plugin: opts.Plugin,
		resync: opts.ResyncInterval, callTimeout: opts.CallTimeout, eps: eps, network: backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the grant reconciler: %w", err)
	}
	if err := (&fenceReconciler{
		Client: mgr.GetClient(), reader: mgr.GetAPIReader(), inCell: true, plugin: opts.Plugin,
		resync: opts.ResyncInterval, callTimeout: opts.CallTimeout, eps: eps, network: backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the fence reconciler: %w", err)
	}
	lease := &providerreport.Lease{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(),
		Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: runtimev1alpha1.ProviderLeaseName(opts.Plugin)}
	if err := mgr.Add(lease); err != nil {
		return nil, fmt.Errorf("adding the provider Lease: %w", err)
	}
	if err := (&providerreport.Reporter{
		Client: mgr.GetClient(), Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: opts.Plugin,
		// The copies in a cell carry no provider label.
		Selector: labels.Everything(), Held: lease.Held, Refuse: cell.CheckAddresses,
		Assess: assess(opts, eps, backend), Advance: lease.Advance, Resync: opts.ResyncInterval, CallTimeout: opts.CallTimeout,
	}).SetupWithManager(mgr, "networkprovider-reports"); err != nil {
		return nil, fmt.Errorf("setting up the host reports: %w", err)
	}
	return mgr, nil
}
