// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"

	coordinationv1 "k8s.io/api/coordination/v1"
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
	"github.com/ectobase/ectobase/internal/cellauthority"
)

// FieldManager is the server-side-apply field manager of every computelet.
const FieldManager = "ectobase-computelet"

// Computelet is the agent of one host. Create it with New and run it with Start.
type Computelet struct {
	mgr      manager.Manager
	lockFile string
}

// New returns a computelet for the host opts describes. Everything it reads
// is its own (cell-apiserver spec §6): its cache holds only the instances and
// grant copies labelled with its host, and it reads its Host and Lease
// directly, by name. A cell refuses it anything else.
func New(opts Options) (*Computelet, error) {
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
	own := labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelHost: opts.HostName})
	mgr, err := ctrl.NewManager(opts.Config, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: opts.MetricsBindAddress},
		// Several computelets may run in one process: tests, and providers
		// that manage more than one host.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&runtimev1alpha1.MachineInstance{}:   {Label: own},
			&runtimev1alpha1.NetworkAttachment{}: {Label: own},
			&runtimev1alpha1.VolumeAttachment{}:  {Label: own},
		}},
		// A host may neither list nor watch Hosts but its own, nor Leases, nor
		// HostAllocations (it gets its own record).
		Client: client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&runtimev1alpha1.Host{}, &coordinationv1.Lease{}, &runtimev1alpha1.HostAllocation{}}}},
	})
	if err != nil {
		return nil, fmt.Errorf("creating the computelet's manager: %w", err)
	}
	eps := &endpoints{}
	// Every ERI call of this process goes through its session (design
	// §4.19): journaled before it is made, refused once the session ends.
	journal := OpenJournal(opts.JournalDir)
	journal.fault = opts.JournalFault
	session := NewSession(journal)
	machineConn := session.Conn(opts.MachineRuntime, nil)
	clients := make(map[string]networkpluginv1alpha1.NetworkPluginClient, len(opts.NetworkPlugins))
	for _, ep := range opts.NetworkPlugins {
		clients[ep.Endpoint] = networkpluginv1alpha1.NewNetworkPluginClient(session.Conn(ep.Conn, eps.pluginName(ep.Endpoint)))
	}
	if err := mgr.Add(&heartbeat{client: mgr.GetClient(), opts: opts, eps: eps, clients: clients, session: journal.Session(),
		journal: journal, eri: session, machines: machinev1alpha1.NewMachineRuntimeClient(machineConn)}); err != nil {
		return nil, fmt.Errorf("adding the heartbeat: %w", err)
	}
	var volumePlugin volumepluginv1alpha1.VolumePluginClient
	if opts.VolumePlugin != nil {
		volumePlugin = volumepluginv1alpha1.NewVolumePluginClient(session.Conn(opts.VolumePlugin, nil))
	}
	if err := (&instanceReconciler{
		Client:          mgr.GetClient(),
		reader:          mgr.GetAPIReader(),
		host:            opts.HostName,
		resync:          opts.ResyncInterval,
		migrationPoll:   min(opts.MigrationPollInterval, opts.ResyncInterval),
		callTimeout:     opts.CallTimeout,
		eps:             eps,
		machines:        machinev1alpha1.NewMachineRuntimeClient(machineConn),
		volumePlugin:    volumePlugin,
		terminatedGrace: opts.TerminatedGrace,
		journal:         journal,
		authority:       cellauthority.Gate{Reader: mgr.GetAPIReader(), MaxClockSkew: opts.MaxClockSkew},
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the instance reconciler: %w", err)
	}
	return &Computelet{mgr: mgr, lockFile: opts.HostLockFile}, nil
}

// Start runs the computelet until ctx is done. With Options.HostLockFile it
// first waits for the host lock (see HostLock), so it never reconciles
// beside another computelet of its host.
func (p *Computelet) Start(ctx context.Context) error {
	if p.lockFile != "" {
		lock, err := LockHost(ctx, p.lockFile)
		if err != nil {
			return err
		}
		defer func() { _ = lock.Release() }()
	}
	return p.mgr.Start(ctx)
}
