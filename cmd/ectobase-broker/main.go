// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"os"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/hostscheduler"
)

func main() {
	var (
		centralKubeconfig       string
		pools                   string
		leaseNamespace          string
		metricsAddr             string
		probeAddr               string
		leaderElect             bool
		leaderElectionNamespace string
	)
	flag.StringVar(&centralKubeconfig, "central-kubeconfig", "", "Kubeconfig for the central cluster.")
	flag.StringVar(&pools, "pools", "", "Comma-separated pools this broker serves.")
	flag.StringVar(&leaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the hosts' Leases, which poollets renew.")
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to; 0 disables it.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	flag.BoolVar(&leaderElect, "leader-elect", false, "Enable leader election in the pool cluster.")
	flag.StringVar(&leaderElectionNamespace, "leader-election-namespace", "", "Namespace for the leader-election lease; required outside a cluster with --leader-elect.")
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	log := ctrl.Log.WithName("setup")

	served := sets.New[string]()
	for _, p := range strings.Split(pools, ",") {
		if p = strings.TrimSpace(p); p != "" {
			served.Insert(p)
		}
	}
	if centralKubeconfig == "" || served.Len() == 0 {
		log.Error(nil, "--central-kubeconfig and --pools are required")
		os.Exit(2)
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(runtimev1alpha1.AddToScheme(scheme))
	utilruntime.Must(computev1alpha1.AddToScheme(scheme))

	centralCfg, err := clientcmd.BuildConfigFromFlags("", centralKubeconfig)
	if err != nil {
		log.Error(err, "loading central kubeconfig")
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress:  probeAddr,
		LeaderElection:          leaderElect,
		LeaderElectionID:        "ectobase-broker.ectobase.dev",
		LeaderElectionNamespace: leaderElectionNamespace,
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{leaseNamespace: {}}},
		}},
	})
	if err != nil {
		log.Error(err, "creating manager")
		os.Exit(1)
	}

	central, err := broker.NewCentralCluster(centralCfg, scheme, sets.List(served))
	if err != nil {
		log.Error(err, "attaching central")
		os.Exit(1)
	}
	if err := mgr.Add(central); err != nil {
		log.Error(err, "adding central to the manager")
		os.Exit(1)
	}
	if err := (&broker.Reconciler{
		Central:       central.GetClient(),
		CentralReader: central.GetAPIReader(),
		Pool:          mgr.GetClient(),
		Pools:         served,
	}).SetupWithManager(mgr, central); err != nil {
		log.Error(err, "setting up broker")
		os.Exit(1)
	}
	if err := (&hostscheduler.Reconciler{
		Client:         mgr.GetClient(),
		LeaseNamespace: leaseNamespace,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the host scheduler")
		os.Exit(1)
	}
	if err := (&broker.CapacityReporter{
		Central:        central.GetClient(),
		Pool:           mgr.GetClient(),
		Pools:          served,
		LeaseNamespace: leaseNamespace,
	}).SetupWithManager(mgr, central); err != nil {
		log.Error(err, "setting up the capacity reporter")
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
