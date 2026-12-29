// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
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
	"github.com/ectobase/ectobase/internal/cellagent"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/pkg/manageroptions"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-cell-agent --cell-kubeconfig=PATH --cell=CELL [--leader-elect=false] [--leader-election-namespace=ectobase-election] [--heartbeat-duration=40s] [--health-interval=30s] [--health-jitter=10s] [--lease-namespace=ectobase-system] [--cell-api-qps=50] [--cell-api-burst=100] [--central-api-qps=50] [--central-api-burst=100] [--metrics-bind-address=:8080] [--health-probe-bind-address=:8081] [--zap-log-level=info] [--zap-devel] [--zap-encoder=json|console] [--zap-stacktrace-level=error] [--zap-time-encoding=epoch]")
		fmt.Fprintln(os.Stderr, err)
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	log := ctrl.Log.WithName("setup")

	ctx := ctrl.SetupSignalHandler()
	kube, namespace, err := inCluster()
	if err != nil {
		log.Error(err, "reaching the Kubernetes that the cell agent runs in")
		os.Exit(1)
	}
	if err := run(ctx, c, kube, namespace); err != nil {
		log.Error(err, "running the cell agent")
		os.Exit(1)
	}
}

// run runs the cell agent until ctx ends. kube is the Kubernetes that it runs in, and namespace
// its own there.
func run(ctx context.Context, c *config, kube kubernetes.Interface, namespace string) error {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(runtimev1alpha1.AddToScheme(scheme))
	utilruntime.Must(computev1alpha1.AddToScheme(scheme))
	credential, err := awaitJoin(ctx, celljoin.Options{Secrets: kube.CoreV1().Secrets(namespace), Cell: c.cell}, c.probeAddr)
	if err != nil {
		return fmt.Errorf("waiting for the cell to join central: %w", err)
	}
	centralCfg := credential.Config()
	c.centralAPI.Apply(centralCfg)
	// The cell verifies central against the configured CA; which central
	// it is (the normalized server and the CA bundle's trust anchors) is
	// recorded in its CellIdentity and compared at every registration pass
	// (spec §3.5).
	endpoint, err := cellagent.CentralEndpointOf(credential.Central())
	if err != nil {
		return fmt.Errorf("checking the central endpoint: %w", err)
	}

	cellCfg, err := clientcmd.BuildConfigFromFlags("", c.cellKubeconfig)
	if err != nil {
		return fmt.Errorf("loading the cell kubeconfig: %w", err)
	}
	c.cellAPI.Apply(cellCfg)
	var lock resourcelock.Interface
	if c.leaderElect {
		if lock, err = election.Lock(rest.CopyConfig(cellCfg), c.leaderElectionNamespace, cellagent.LeaderElectionID, election.RenewDeadline); err != nil {
			return fmt.Errorf("creating the leader-election lock: %w", err)
		}
	}
	// The manager's recorder provider is lazy and nothing in the cell agent asks
	// it for a recorder: the cell agent emits no Events (cell-apiserver spec
	// §3.4; test/cell/election_test.go).
	mgr, err := ctrl.NewManager(cellCfg, manageroptions.WaitForServer(ctx, ctrl.Options{
		Scheme:                              scheme,
		Metrics:                             metricsserver.Options{BindAddress: c.metricsAddr},
		HealthProbeBindAddress:              c.probeAddr,
		LeaderElection:                      c.leaderElect,
		LeaderElectionID:                    cellagent.LeaderElectionID,
		LeaderElectionNamespace:             c.leaderElectionNamespace,
		RenewDeadline:                       ptr.To(election.RenewDeadline),
		LeaderElectionResourceLockInterface: lock, // no Events (cell-apiserver spec §3.4)
		Cache:                               cellagent.CellCacheOptions(c.leaseNamespace),
	}))
	if err != nil {
		return fmt.Errorf("creating manager: %w", err)
	}

	// Central's ectobase API may be down when the cell agent starts (central
	// is out): the heartbeat Lease (central's kube-apiserver) is renewed
	// from a previously confirmed registration, and the controllers that
	// need central's ectobase API are attached once it confirms the
	// registration (Assemble).
	if _, err := cellagent.Assemble(mgr, cellagent.Config{
		Cell:              c.cell,
		CentralConfig:     centralCfg,
		CentralEndpoint:   endpoint,
		LeaseNamespace:    c.leaseNamespace,
		HeartbeatDuration: c.heartbeatDuration,
		Health:            cellagent.Cadence{Interval: c.healthInterval, Jitter: c.healthJitter},
		Credential:        credential,
		ConfigMaps:        kube.CoreV1().ConfigMaps(namespace),
	}); err != nil {
		return fmt.Errorf("assembling the cell agent: %w", err)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("adding health check: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return fmt.Errorf("adding ready check: %w", err)
	}
	// A registration that was confirmed and then conflicts stops the
	// manager (cellagent.RegistrationLoop), and so does a new address or CA of
	// central (celljoin.Credential): the process exits.
	return mgr.Start(ctx)
}
