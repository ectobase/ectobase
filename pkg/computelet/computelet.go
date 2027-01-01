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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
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
	eps := &endpoints{changed: make(chan event.GenericEvent, 1)}
	// Every ERI call of this process goes through its session (design
	// §4.19): journaled before it is made, refused once the session ends.
	journal := OpenJournal(opts.JournalDir)
	journal.fault = opts.JournalFault
	journal.SetBoot(opts.BootID)
	session := NewSession(journal)
	runtime := runtimeSocket(opts.MachineRuntime)
	machineConn := session.runtimeConn(runtime)
	if err := mgr.Add(&heartbeat{client: mgr.GetClient(), reader: mgr.GetAPIReader(), opts: opts, eps: eps, runtime: runtime, sockets: newPluginSockets(opts.PluginDir, opts.Plugins), session: journal.Session(),
		journal: journal, eri: session, machines: machinev1alpha1.NewMachineRuntimeClient(machineConn), promises: machineConn.promises}); err != nil {
		return nil, fmt.Errorf("adding the heartbeat: %w", err)
	}

	if err := (&instanceReconciler{
		Client:        mgr.GetClient(),
		reader:        mgr.GetAPIReader(),
		host:          opts.HostName,
		resync:        opts.ResyncInterval,
		restage:       opts.RestageInterval,
		migrationPoll: min(opts.MigrationPollInterval, opts.ResyncInterval),
		callTimeout:   opts.CallTimeout,
		eps:           eps,
		machines:      machinev1alpha1.NewMachineRuntimeClient(machineConn),

		terminatedGrace: opts.TerminatedGrace,
		journal:         journal,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the instance reconciler: %w", err)
	}
	if opts.ConsoleAddress != "" {
		if err := mgr.Add(&consoleServer{host: opts.HostName, address: opts.ConsoleAddress, config: opts.Config, reader: mgr.GetClient(),
			machines: machinev1alpha1.NewMachineRuntimeClient(machineConn), openTimeout: opts.CallTimeout}); err != nil {
			return nil, fmt.Errorf("adding the console server: %w", err)
		}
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
