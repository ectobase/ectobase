// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkpoollet

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// FieldManager is the server-side-apply field manager of every
// networkpoollet's grant status and finalizer. Two classes never serve one
// grant. Its Fence entries have a manager per class
// (runtimev1alpha1.FenceEnforcerFieldManager).
const FieldManager = "ectobase-networkpoollet"

// NetworkPoollet is the agent of one network provider class. Create it with
// New and run it with Start, or both with Run.
type NetworkPoollet struct {
	mgr manager.Manager
}

// New returns a networkpoollet for the class opts describes.
func New(opts Options) (*NetworkPoollet, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, runtimev1alpha1.AddToScheme, computev1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			return nil, err
		}
	}
	mgr, err := ctrl.NewManager(opts.Config, opts.managerOptions(scheme))
	if err != nil {
		return nil, fmt.Errorf("creating the networkpoollet's manager: %w", err)
	}
	eps := &endpoint{conn: opts.NetworkRuntime, interval: opts.ResyncInterval, timeout: opts.CallTimeout}
	if err := mgr.Add(eps); err != nil {
		return nil, fmt.Errorf("adding the endpoint check: %w", err)
	}
	backend := networkruntimev1alpha1.NewNetworkRuntimeClient(opts.NetworkRuntime)
	if err := (&grantReconciler{
		Client:      mgr.GetClient(),
		reader:      mgr.GetAPIReader(),
		class:       opts.Class,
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
		class:       opts.Class,
		resync:      opts.ResyncInterval,
		callTimeout: opts.CallTimeout,
		eps:         eps,
		network:     backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the fence reconciler: %w", err)
	}
	// opts.Class is the plugin name the grants' provider label carries.
	if err := mgr.Add(&providerLease{client: mgr.GetClient(), plugin: opts.Class, namespace: opts.ProviderLeaseNamespace}); err != nil {
		return nil, fmt.Errorf("adding the provider Lease: %w", err)
	}
	return &NetworkPoollet{mgr: mgr}, nil
}

// Start runs the networkpoollet until ctx is done.
func (p *NetworkPoollet) Start(ctx context.Context) error {
	return p.mgr.Start(ctx)
}

// Run creates a networkpoollet for opts and runs it until ctx is done.
func Run(ctx context.Context, opts Options) error {
	p, err := New(opts)
	if err != nil {
		return err
	}
	return p.Start(ctx)
}
