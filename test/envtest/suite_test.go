// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package envtest_test runs the whole of core against fake ERI hosts:
//   - central runs the instance controller, the scheduler, the fake network
//     provider, the volume scheduler and a volumepoollet on a fake
//     VolumeRuntime
//   - the pool cluster runs the broker, with the host scheduler and the
//     capacity reporter, and two poollets on fake hosts
package envtest_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/poollet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const goldenPool = "pool-a"

// fakeHost is one fake ERI host and the poollet that runs it.
type fakeHost struct {
	name     string
	machines machinev1alpha1.MachineRuntimeClient
	network  *fake.NetworkNode

	machineConn, networkConn grpc.ClientConnInterface
	poolCfg                  *rest.Config
	// stop stops the host's poollet; start runs a new one.
	stop func()
}

var (
	central, pool client.Client
	hosts         []*fakeHost
	storage       *teststorage.Storage
)

func TestGoldenPath(t *testing.T) {
	SetDefaultEventuallyPollingInterval(200 * time.Millisecond)
	SetDefaultEventuallyTimeout(60 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "golden path suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()

	By("starting central with the instance controller, the scheduler and the fake network provider")
	c, centralCfg := testenv.Start(scheme)
	central = c
	centralMgr, err := ctrl.NewManager(centralCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	Expect((&instance.Reconciler{Client: centralMgr.GetClient()}).SetupWithManager(centralMgr)).To(Succeed())
	Expect((&scheduler.Reconciler{Client: centralMgr.GetClient()}).SetupWithManager(centralMgr)).To(Succeed())
	Expect((&fakes.Provider{Client: centralMgr.GetClient()}).SetupWithManager(centralMgr)).To(Succeed())
	testenv.RunManager(centralMgr)

	By("starting central's storage: the volume scheduler and a volumepoollet on a fake VolumeRuntime")
	storage = teststorage.Start(ctx, central, centralCfg, scheme, "vpool-golden")

	Expect(central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	})).To(Succeed())
	// No status: the pool's capacity reporter reports it.
	Expect(central.Create(ctx, &computev1alpha1.MachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: goldenPool, Labels: map[string]string{"golden": goldenPool}},
	})).To(Succeed())

	By("starting the pool cluster with the broker, the host scheduler and the capacity reporter")
	p, poolCfg := testenv.StartPool(scheme)
	pool = p
	Expect(pool.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultHostLeaseNamespace}})).To(Succeed())
	// The same manager options as cmd/ectobase-broker: Leases are cached in
	// the lease namespace only.
	poolMgr, err := ctrl.NewManager(poolCfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{runtimev1alpha1.DefaultHostLeaseNamespace: {}}},
		}},
	})
	Expect(err).NotTo(HaveOccurred())
	centralCluster, err := broker.NewCentralCluster(centralCfg, scheme, []string{goldenPool})
	Expect(err).NotTo(HaveOccurred())
	Expect(poolMgr.Add(centralCluster)).To(Succeed())
	Expect((&broker.Reconciler{
		Central:       centralCluster.GetClient(),
		CentralReader: centralCluster.GetAPIReader(),
		Pool:          poolMgr.GetClient(),
		Pools:         sets.New(goldenPool),
	}).SetupWithManager(poolMgr, centralCluster)).To(Succeed())
	Expect((&hostscheduler.Reconciler{
		Client:         poolMgr.GetClient(),
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
	}).SetupWithManager(poolMgr)).To(Succeed())
	Expect((&broker.CapacityReporter{
		Central:        centralCluster.GetClient(),
		Pool:           poolMgr.GetClient(),
		Pools:          sets.New(goldenPool),
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
	}).SetupWithManager(poolMgr, centralCluster)).To(Succeed())
	testenv.RunManager(poolMgr)

	By("starting two poollets on fake hosts of 2 cpu and 2Gi each")
	for _, name := range []string{"host-1", "host-2"} {
		machines, network := fake.NewMachineRuntime(), fake.NewNetworkNode()
		h := &fakeHost{
			name:        name,
			machineConn: fake.Serve(GinkgoT(), machines.Register),
			networkConn: fake.Serve(GinkgoT(), network.Register),
			network:     network,
			poolCfg:     poolCfg,
		}
		h.machines = machinev1alpha1.NewMachineRuntimeClient(h.machineConn)
		h.start()
		DeferCleanup(func() { h.stop() })
		hosts = append(hosts, h)
	}
})

// start runs a poollet for h until stop is called.
func (h *fakeHost) start() {
	pl, err := poollet.New(poollet.Options{
		HostName: h.name,
		Pool:     goldenPool,
		Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		},
		Config:         h.poolCfg,
		MachineRuntime: h.machineConn,
		NetworkNode:    h.networkConn,
		ResyncInterval: time.Second,
		LeaseDuration:  8 * time.Second,
	})
	Expect(err).NotTo(HaveOccurred())
	pctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(pl.Start(pctx)).To(Succeed())
	}()
	h.stop = func() {
		cancel()
		<-done
	}
}
