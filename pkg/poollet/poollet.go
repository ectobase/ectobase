// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// FieldManager is the server-side-apply field manager of every poollet.
const FieldManager = "ectobase-poollet"

// Poollet is the agent of one host. Create it with New and run it with Start.
type Poollet struct {
	mgr manager.Manager
}

// New returns a poollet for the host opts describes. It caches only the
// instances bound to that host; grant copies are cached pool-wide, since they
// carry no host label.
func New(opts Options) (*Poollet, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	mgr, err := ctrl.NewManager(opts.Config, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: opts.MetricsBindAddress},
		// Several poollets may run in one process: tests, and providers
		// that manage more than one host.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&runtimev1alpha1.MachineInstance{}: {
				Label: labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelHost: opts.HostName}),
			},
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("creating the poollet's manager: %w", err)
	}
	eps := &endpoints{}
	clients := make(map[string]networkpluginv1alpha1.NetworkPluginClient, len(opts.NetworkPlugins))
	for _, ep := range opts.NetworkPlugins {
		clients[ep.Endpoint] = networkpluginv1alpha1.NewNetworkPluginClient(ep.Conn)
	}
	if err := mgr.Add(&heartbeat{client: mgr.GetClient(), opts: opts, eps: eps, clients: clients}); err != nil {
		return nil, fmt.Errorf("adding the heartbeat: %w", err)
	}
	var volumePlugin volumepluginv1alpha1.VolumePluginClient
	if opts.VolumePlugin != nil {
		volumePlugin = volumepluginv1alpha1.NewVolumePluginClient(opts.VolumePlugin)
	}
	if err := (&instanceReconciler{
		Client:          mgr.GetClient(),
		reader:          mgr.GetAPIReader(),
		host:            opts.HostName,
		resync:          opts.ResyncInterval,
		migrationPoll:   min(opts.MigrationPollInterval, opts.ResyncInterval),
		callTimeout:     opts.CallTimeout,
		eps:             eps,
		machines:        machinev1alpha1.NewMachineRuntimeClient(opts.MachineRuntime),
		volumePlugin:    volumePlugin,
		terminatedGrace: opts.TerminatedGrace,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the instance reconciler: %w", err)
	}
	return &Poollet{mgr: mgr}, nil
}

// Start runs the poollet until ctx is done.
func (p *Poollet) Start(ctx context.Context) error {
	return p.mgr.Start(ctx)
}
