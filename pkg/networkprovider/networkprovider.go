// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

// FieldManager is the server-side-apply field manager of every
// networkprovider's grant status and finalizer. Two plugins never serve one
// grant. Its Fence entries have a manager per plugin
// (runtimev1alpha1.FenceEnforcerFieldManager).
const FieldManager = "ectobase-networkprovider"

// NetworkProvider is the agent of one network plugin. Create it with
// New and run it with Start, or both with Run.
type NetworkProvider struct {
	// mgr serves central; nil with cells.
	mgr manager.Manager
	// connections are central and the cells, each kept up on its own.
	connections []cellconn.Connection
	// cells is what the cells' side knows of the backend. It is checked by
	// this process itself: central's check needs central.
	cells *endpoint
}

// New returns a networkprovider for the plugin opts describes.
func New(opts Options) (*NetworkProvider, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
	if len(opts.Cells) == 0 {
		mgr, err := newCentral(opts)
		if err != nil {
			return nil, err
		}
		return &NetworkProvider{mgr: mgr}, nil
	}
	p := &NetworkProvider{
		connections: []cellconn.Connection{{Name: "central", New: func(context.Context) (manager.Manager, error) { return newCentral(opts) }}},
		cells:       &endpoint{plugin: opts.Plugin, conn: opts.NetworkRuntime, interval: opts.ResyncInterval, timeout: opts.CallTimeout},
	}
	for _, cell := range opts.Cells {
		p.connections = append(p.connections, cellconn.Connection{Name: "cell/" + cell.Name,
			New: func(ctx context.Context) (manager.Manager, error) { return newCell(ctx, opts, cell, p.cells) }})
	}
	return p, nil
}

// Start runs the networkprovider until ctx is done. Without cells it also ends,
// with an error, when it loses its leader election or cannot read central. With
// cells it goes on: see cellconn.Run.
func (p *NetworkProvider) Start(ctx context.Context) error {
	if p.mgr != nil {
		return p.mgr.Start(ctx)
	}
	go func() { _ = p.cells.Start(ctx) }()
	return cellconn.Run(ctx, p.connections)
}

// newCentral returns a manager that serves central.
func newCentral(opts Options) (manager.Manager, error) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, runtimev1alpha1.AddToScheme, computev1alpha1.AddToScheme, networkingv1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			return nil, err
		}
	}
	mgr, err := ctrl.NewManager(opts.Config, opts.managerOptions(scheme))
	if err != nil {
		return nil, fmt.Errorf("creating the networkprovider's manager: %w", err)
	}
	eps := &endpoint{client: mgr.GetClient(), reader: mgr.GetAPIReader(), plugin: opts.Plugin,
		conn: opts.NetworkRuntime, interval: opts.ResyncInterval, timeout: opts.CallTimeout}
	if err := mgr.Add(eps); err != nil {
		return nil, fmt.Errorf("adding the endpoint check: %w", err)
	}
	backend := networkruntimev1alpha1.NewNetworkRuntimeClient(opts.NetworkRuntime)
	if err := (&grantReconciler{
		Client:      mgr.GetClient(),
		reader:      mgr.GetAPIReader(),
		plugin:      opts.Plugin,
		resync:      opts.ResyncInterval,
		callTimeout: opts.CallTimeout,
		eps:         eps,
		hooks:       opts.Hooks,
		network:     backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the grant reconciler: %w", err)
	}
	if err := (&fenceReconciler{
		Client:      mgr.GetClient(),
		reader:      mgr.GetAPIReader(),
		plugin:      opts.Plugin,
		resync:      opts.ResyncInterval,
		callTimeout: opts.CallTimeout,
		eps:         eps,
		network:     backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the fence reconciler: %w", err)
	}
	lease := &providerreport.Lease{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(),
		Namespace: opts.ProviderLeaseNamespace, Name: runtimev1alpha1.ProviderLeaseName(opts.Plugin)}
	if err := mgr.Add(lease); err != nil {
		return nil, fmt.Errorf("adding the provider Lease: %w", err)
	}
	// The plugin's readiness per host incarnation (design §4.26, plan B
	// PR.3); its UID is its NetworkPlugin's.
	if err := (&providerreport.Reporter{
		Client:   mgr.GetClient(),
		Kind:     runtimev1alpha1.ProviderNetworkPlugin,
		Name:     opts.Plugin,
		Selector: labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelProvider: opts.Plugin}),
		UID: func(ctx context.Context) (types.UID, error) {
			return registration(ctx, mgr.GetAPIReader(), opts.Plugin)
		},
		Assess:      assess(opts, backend),
		Advance:     lease.Advance,
		Resync:      opts.ResyncInterval,
		CallTimeout: opts.CallTimeout,
	}).SetupWithManager(mgr, "networkprovider-reports"); err != nil {
		return nil, fmt.Errorf("setting up the host reports: %w", err)
	}
	return mgr, nil
}

// assess asks backend about hosts, with their addresses only if it fences by
// subject: such a backend holds a Commit's binding against them.
func assess(opts Options, backend networkruntimev1alpha1.NetworkRuntimeClient) func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
	return func(ctx context.Context, hosts []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
		by, err := hostFencingOf(ctx, opts.NetworkRuntime, opts.CallTimeout)
		if err != nil {
			return nil, err
		}
		if !by.subjects {
			for _, h := range hosts {
				h.Addresses = nil
			}
		}
		resp, err := backend.AssessHosts(ctx, &networkruntimev1alpha1.AssessHostsRequest{Hosts: hosts})
		if !by.subjects && !by.generations {
			// Whatever it says of its exclusion: it cannot cut off a lost host, and that is
			// what whoever recovers a Machine asks for (hosteligibility.Declares).
			for _, h := range resp.GetHosts() {
				h.ExclusionGuarantee = false
			}
		}
		return resp.GetHosts(), err
	}
}

// Run creates a networkprovider for opts and runs it until ctx is done.
func Run(ctx context.Context, opts Options) error {
	p, err := New(opts)
	if err != nil {
		return err
	}
	return p.Start(ctx)
}
