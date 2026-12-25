// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/election"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-broker --cell-kubeconfig=PATH --cell=CELL [--leader-elect=false] [--leader-election-namespace=ectobase-election] [--heartbeat-duration=40s] [--health-interval=30s] [--health-jitter=10s] [--lease-namespace=ectobase-system] [--cell-api-qps=50] [--cell-api-burst=100] [--central-api-qps=50] [--central-api-burst=100] [--metrics-bind-address=:8080] [--health-probe-bind-address=:8081] [--zap-log-level=info] [--zap-devel] [--zap-encoder=json|console] [--zap-stacktrace-level=error] [--zap-time-encoding=epoch]")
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
	utilruntime.Must(runtimev1alpha1.AddToScheme(scheme))
	utilruntime.Must(computev1alpha1.AddToScheme(scheme))

	ctx := ctrl.SetupSignalHandler()
	kube, namespace, err := inCluster()
	if err != nil {
		log.Error(err, "reaching the Kubernetes that the broker runs in")
		os.Exit(1)
	}
	credential, err := awaitJoin(ctx, celljoin.Options{Secrets: kube.CoreV1().Secrets(namespace), Cell: c.cell}, c.probeAddr)
	if err != nil {
		log.Error(err, "waiting for the cell to join central")
		os.Exit(1)
	}
	centralCfg := credential.Config()
	c.centralAPI.Apply(centralCfg)
	// The cell verifies central against the configured CA; which central
	// it is (the normalized server and the CA bundle's trust anchors) is
	// recorded in its CellIdentity and compared at every registration pass
	// (spec §3.5).
	endpoint, err := broker.CentralEndpointOf(credential.Central())
	if err != nil {
		log.Error(err, "checking the central endpoint")
		os.Exit(1)
	}

	cellCfg, err := clientcmd.BuildConfigFromFlags("", c.cellKubeconfig)
	if err != nil {
		log.Error(err, "loading the cell kubeconfig")
		os.Exit(1)
	}
	c.cellAPI.Apply(cellCfg)
	var lock resourcelock.Interface
	if c.leaderElect {
		if lock, err = election.Lock(rest.CopyConfig(cellCfg), c.leaderElectionNamespace, broker.LeaderElectionID, election.RenewDeadline); err != nil {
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
		RenewDeadline:                       ptr.To(election.RenewDeadline),
		LeaderElectionResourceLockInterface: lock, // no Events (cell-apiserver spec §3.4)
		Cache:                               broker.CellCacheOptions(c.leaseNamespace),
	})
	if err != nil {
		log.Error(err, "creating manager")
		os.Exit(1)
	}

	// Central's ectobase API may be down when the broker starts (a regional
	// outage): the heartbeat Lease (central's kube-apiserver) is renewed
	// from a previously confirmed registration, and the controllers that
	// need central's ectobase API are attached once it confirms the
	// registration (Assemble).
	if _, err := broker.Assemble(mgr, broker.Config{
		Cell:              c.cell,
		CentralConfig:     centralCfg,
		CentralEndpoint:   endpoint,
		LeaseNamespace:    c.leaseNamespace,
		HeartbeatDuration: c.heartbeatDuration,
		Health:            broker.Cadence{Interval: c.healthInterval, Jitter: c.healthJitter},
		Credential:        credential,
		ConfigMaps:        kube.CoreV1().ConfigMaps(namespace),
	}); err != nil {
		log.Error(err, "assembling the broker")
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
	// A registration that was confirmed and then conflicts stops the
	// manager (broker.RegistrationLoop), and so does a new address or CA of
	// central (celljoin.Credential): the process exits.
	if err := mgr.Start(ctx); err != nil {
		log.Error(err, "running manager")
		os.Exit(1)
	}
}
