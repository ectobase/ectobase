// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The broker under test serves servedPool only; otherPool exists so specs can
// place instances where this broker must not deliver them.
const (
	servedPool = "pool-a"
	otherPool  = "pool-b"
)

var (
	central  client.Client
	pool     client.Client
	provider *fakes.Provider

	// centralCfg and scheme let specs attach their own view of central.
	centralCfg *rest.Config
	scheme     *runtime.Scheme
)

func TestBroker(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "broker suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme = testenv.Scheme()

	By("starting central with the instance controller, the scheduler, a fake network provider and storage")
	centralCfg = startCentral(scheme)

	By("creating a machine class and two pools in central")
	class := &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	}
	Expect(central.Create(ctx, class)).To(Succeed())
	for _, name := range []string{servedPool, otherPool} {
		p := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"broker-test": name}}}
		Expect(central.Create(ctx, p)).To(Succeed())
		status := computeac.MachinePool(name).WithStatus(computeac.MachinePoolStatus().WithClasses(
			computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(1000).WithAllocated(0)).WithNetworkProfiles(testenv.EvpnProfile()))
		Expect(central.Status().Apply(ctx, status, client.FieldOwner("test-pool"), client.ForceOwnership)).To(Succeed())
	}

	By("starting the served pool's cell and the broker on it")
	var poolCfg = startPool(scheme)
	mgr, err := ctrl.NewManager(poolCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	centralCluster, err := broker.NewCentralCluster(centralCfg, scheme, []string{servedPool})
	Expect(err).NotTo(HaveOccurred())
	Expect(mgr.Add(centralCluster)).To(Succeed())
	Expect((&broker.Reconciler{
		Central:       centralCluster.GetClient(),
		CentralReader: centralCluster.GetAPIReader(),
		Pool:          mgr.GetClient(),
		Pools:         sets.New(servedPool),
	}).SetupWithManager(mgr, centralCluster)).To(Succeed())
	testenv.RunManager(mgr)
})

func startCentral(scheme *runtime.Scheme) *rest.Config {
	c, cfg := testenv.Start(scheme)
	central = c
	testenv.CreateNetworkClass(context.Background(), c, "evpn", "evpn")
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	Expect((&instance.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	Expect((&scheduler.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	provider = &fakes.Provider{Client: mgr.GetClient()}
	Expect(provider.SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
	teststorage.Start(context.Background(), c, cfg, scheme, "vpool-broker")
	return cfg
}

// startPool starts the served pool's cell and returns the broker's
// identity on it.
func startPool(scheme *runtime.Scheme) *rest.Config {
	c, cell := testenv.StartPool(scheme, servedPool)
	pool = c
	return cell.BrokerConfig()
}
