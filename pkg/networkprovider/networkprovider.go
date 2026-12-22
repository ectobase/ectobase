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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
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
	mgr manager.Manager
}

// New returns a networkprovider for the plugin opts describes.
func New(opts Options) (*NetworkProvider, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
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
			p := &networkingv1alpha1.NetworkPlugin{}
			if err := mgr.GetAPIReader().Get(ctx, client.ObjectKey{Name: opts.Plugin}, p); err != nil {
				return "", client.IgnoreNotFound(err)
			}
			return p.UID, nil
		},
		Assess: func(ctx context.Context, hosts []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			addresses, err := addressFencing(ctx, opts.NetworkRuntime, opts.CallTimeout)
			if err != nil {
				return nil, err
			}
			if !addresses {
				for _, h := range hosts {
					h.Addresses = nil
				}
			}
			resp, err := backend.AssessHosts(ctx, &networkruntimev1alpha1.AssessHostsRequest{Hosts: hosts})
			return resp.GetHosts(), err
		},
		Advance:     lease.Advance,
		Resync:      opts.ResyncInterval,
		CallTimeout: opts.CallTimeout,
	}).SetupWithManager(mgr, "networkprovider-reports"); err != nil {
		return nil, fmt.Errorf("setting up the host reports: %w", err)
	}
	return &NetworkProvider{mgr: mgr}, nil
}

// Start runs the networkprovider until ctx is done.
func (p *NetworkProvider) Start(ctx context.Context) error {
	return p.mgr.Start(ctx)
}

// Run creates a networkprovider for opts and runs it until ctx is done.
func Run(ctx context.Context, opts Options) error {
	p, err := New(opts)
	if err != nil {
		return err
	}
	return p.Start(ctx)
}
