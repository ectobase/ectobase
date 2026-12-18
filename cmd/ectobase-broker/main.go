// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-broker --central-kubeconfig=PATH --cell-kubeconfig=PATH --pools=POOL[,POOL...] [--leader-elect=false] [--leader-election-namespace=ectobase-election] [--host-grace=2m] [--pool-lease-duration=40s] [--pool-lease-namespace=NS]")
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	log := ctrl.Log.WithName("setup")
	served := c.pools

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(runtimev1alpha1.AddToScheme(scheme))
	utilruntime.Must(computev1alpha1.AddToScheme(scheme))

	centralCfg, err := clientcmd.BuildConfigFromFlags("", c.centralKubeconfig)
	if err != nil {
		log.Error(err, "loading central kubeconfig")
		os.Exit(1)
	}

	cellCfg, err := clientcmd.BuildConfigFromFlags("", c.cellKubeconfig)
	if err != nil {
		log.Error(err, "loading the cell kubeconfig")
		os.Exit(1)
	}
	var lock resourcelock.Interface
	if c.leaderElect {
		if lock, err = broker.LeaderElectionLock(rest.CopyConfig(cellCfg), c.leaderElectionNamespace, broker.LeaderElectionID, broker.LeaderElectionRenewDeadline); err != nil {
			log.Error(err, "creating the leader-election lock")
			os.Exit(1)
		}
	}
	// The manager's recorder provider is lazy and nothing in the broker asks
	// it for a recorder: the broker emits no Events (cell-apiserver spec
	// §3.4; test/cell/election_test.go).
	mgr, err := ctrl.NewManager(cellCfg, ctrl.Options{
		Scheme:                              scheme,
		Metrics:                             metricsserver.Options{BindAddress: c.metricsAddr},
		HealthProbeBindAddress:              c.probeAddr,
		LeaderElection:                      c.leaderElect,
		LeaderElectionID:                    broker.LeaderElectionID,
		LeaderElectionNamespace:             c.leaderElectionNamespace,
		RenewDeadline:                       ptr.To(broker.LeaderElectionRenewDeadline),
		LeaderElectionResourceLockInterface: lock, // no Events (cell-apiserver spec §3.4)
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{c.leaseNamespace: {}}},
		}},
	})
	if err != nil {
		log.Error(err, "creating manager")
		os.Exit(1)
	}

	// Central's ectobase API may be down when the broker starts (a regional
	// outage): the pool Leases (central's kube-apiserver) are renewed
	// through a plain client from the start, and the controllers that need
	// central's ectobase API are attached once it answers (CentralAttacher).
	centralLeases, err := client.New(centralCfg, client.Options{Scheme: scheme})
	if err != nil {
		log.Error(err, "creating central's Lease client")
		os.Exit(1)
	}
	if err := mgr.Add(&broker.CentralAttacher{
		Attach: func() (cluster.Cluster, error) {
			return broker.AttachCentral(centralCfg, scheme, sets.List(served), 10*time.Second)
		},
		Add: mgr.Add,
		Setup: func(central cluster.Cluster) error {
			if err := (&broker.Reconciler{
				Central:       central.GetClient(),
				CentralReader: central.GetAPIReader(),
				Pool:          mgr.GetClient(),
				PoolReader:    mgr.GetAPIReader(),
				Pools:         served,
			}).SetupWithManager(mgr, central); err != nil {
				return fmt.Errorf("setting up broker: %w", err)
			}
			if err := (&broker.CapacityReporter{
				Central:            central.GetClient(),
				Pool:               mgr.GetClient(),
				Pools:              served,
				LeaseNamespace:     c.leaseNamespace,
				LostHostQuarantine: c.lostHostQuarantine,
			}).SetupWithManager(mgr, central); err != nil {
				return fmt.Errorf("setting up the capacity reporter: %w", err)
			}
			return nil
		},
	}); err != nil {
		log.Error(err, "adding the central attacher")
		os.Exit(1)
	}
	if err := (&hostscheduler.Reconciler{
		Client:             mgr.GetClient(),
		LeaseNamespace:     c.leaseNamespace,
		LostHostQuarantine: c.lostHostQuarantine,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the host scheduler")
		os.Exit(1)
	}
	if err := (&hostwatch.Reconciler{
		Client:         mgr.GetClient(),
		LeaseNamespace: c.leaseNamespace,
		Grace:          c.hostGrace,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "setting up the hostwatch")
		os.Exit(1)
	}
	if err := mgr.Add(&broker.PoolLeaseRenewer{
		Central:   centralLeases,
		Pools:     served,
		Namespace: c.poolLeaseNamespace,
		Duration:  c.poolLeaseDuration,
	}); err != nil {
		log.Error(err, "adding the pool Lease renewer")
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
