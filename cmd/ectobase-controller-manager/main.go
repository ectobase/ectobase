// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/cellproviders"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/controllers/volumescheduler"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	log := ctrl.Log.WithName("setup")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(computev1alpha1.AddToScheme(scheme))
	utilruntime.Must(runtimev1alpha1.AddToScheme(scheme))
	utilruntime.Must(storagev1alpha1.AddToScheme(scheme))
	utilruntime.Must(networkingv1alpha1.AddToScheme(scheme))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: c.metricsAddr},
		HealthProbeBindAddress:  c.probeAddr,
		LeaderElection:          c.leaderElect,
		LeaderElectionID:        "ectobase-controller-manager.ectobase.dev",
		LeaderElectionNamespace: c.leaderElectionNamespace,
		// The provider watches read the central providers' Leases;
		// the CellReconciler the cells' heartbeat Leases, principals, agent
		// ServiceAccounts and their RBAC objects (cell.Objects), and only
		// those.
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}:  {Namespaces: map[string]cache.Config{c.providerLeaseNamespace: {}, computev1alpha1.CellNamespace: {}}},
			&corev1.ServiceAccount{}: {Namespaces: map[string]cache.Config{computev1alpha1.CellNamespace: {}, computev1alpha1.CellAgentNamespace: {}}},
			&rbacv1.Role{}:           {Namespaces: map[string]cache.Config{computev1alpha1.CellNamespace: {}}},
			&rbacv1.RoleBinding{}:    {Namespaces: map[string]cache.Config{computev1alpha1.CellNamespace: {}}},
		}},
	})
	if err != nil {
		log.Error(err, "creating manager")
		os.Exit(1)
	}

	if err := (&instance.Reconciler{Client: mgr.GetClient(), LeaseNamespace: c.providerLeaseNamespace}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up instance controller")
		os.Exit(1)
	}
	if err := (&scheduler.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up scheduler")
		os.Exit(1)
	}
	// The provider Leases share the pool Leases' namespace, the only one
	// whose Leases the manager caches.
	if err := (&scheduler.ProviderReconciler{Client: mgr.GetClient(), LeaseNamespace: c.providerLeaseNamespace}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the network provider watch")
		os.Exit(1)
	}
	if err := (&scheduler.VolumeProviderReconciler{ProviderReconciler: scheduler.ProviderReconciler{Client: mgr.GetClient(), LeaseNamespace: c.providerLeaseNamespace}}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the volume provider watch")
		os.Exit(1)
	}
	if err := (&volumescheduler.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up volume scheduler")
		os.Exit(1)
	}
	if err := (&lifecycle.Reconciler{
		Client:             mgr.GetClient(),
		AdvanceBackoff:     c.advanceBackoff,
		MaxAdvanceBackoff:  c.maxAdvanceBackoff,
		PrepareTimeout:     c.migrationPrepareTimeout,
		MigrationTimeout:   c.migrationTimeout,
		OfflineStopTimeout: c.offlineStopTimeout,
		DrainConcurrency:   c.drainConcurrency,
		LeaseNamespace:     c.providerLeaseNamespace,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the lifecycle controller")
		os.Exit(1)
	}
	if err := (&cell.Reconciler{
		Client:           mgr.GetClient(),
		APIReader:        mgr.GetAPIReader(),
		CellGrace:        c.cellGrace,
		HealthDeadline:   c.cellHealthDeadline,
		LeaseDurationMax: c.cellLeaseDurationMax,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the CellReconciler")
		os.Exit(1)
	}
	// The providers each cell's broker discovers (design §4.26).
	if err := (&cellproviders.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the cell providers projection")
		os.Exit(1)
	}
	if err := (&cellproviders.ReportReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the cells' provider reports")
		os.Exit(1)
	}
	// A provider that is not live, by its provider Lease, has no current report.
	if err := (&cellproviders.LivenessReconciler{Client: mgr.GetClient(), LeaseNamespace: c.providerLeaseNamespace}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the provider liveness")
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		log.Error(err, "adding health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		log.Error(err, "adding ready check")
		os.Exit(1)
	}

	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "running manager")
		os.Exit(1)
	}
}
