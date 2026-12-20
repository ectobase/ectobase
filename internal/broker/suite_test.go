// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/cellconfig"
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
	// refusals are the suite broker's refused deliveries (B-frozen).
	refusals = &broker.DeliveryRefusals{}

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
		testenv.CreatePlaceablePool(ctx, central, name, map[string]string{"broker-test": name})
		status := computeac.MachinePool(name).WithStatus(computeac.MachinePoolStatus().WithClasses(
			computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(1000).WithAllocated(0)).WithNetworkProfiles(testenv.EvpnProfile()))
		Expect(central.Status().Apply(ctx, status, client.FieldOwner("test-pool"), client.ForceOwnership)).To(Succeed())
	}

	By("starting the served pool's cell and the broker on it")
	var poolCfg = startPool(scheme)
	mgr, err := ctrl.NewManager(poolCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	centralCluster, err := broker.NewCentralCluster(registeredPrincipal(ctx, servedPool), scheme, "cell-"+servedPool, servedPool)
	Expect(err).NotTo(HaveOccurred())
	Expect(mgr.Add(centralCluster)).To(Succeed())
	Expect((&broker.Reconciler{
		Central:       centralCluster.GetClient(),
		CentralReader: centralCluster.GetAPIReader(),
		Pool:          mgr.GetClient(),
		PoolName:      servedPool,
		Refusals:      refusals,
		Config:        cellconfig.NewReader(mgr.GetClient()).Get,
	}).SetupWithManager(mgr, centralCluster)).To(Succeed())
	// The cell's CellIdentity, which carries DeliveryHealthy (the suite runs no
	// registration loop to create it).
	Expect(pool.Create(ctx, &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: "cell-" + servedPool, UID: "c1"},
			Central: runtimev1alpha1.CentralEndpoint{Server: "https://central.example:6443", TrustAnchors: []string{strings.Repeat("a", 64)}}},
		Status: runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending}})).To(Succeed())
	Expect(mgr.Add(&broker.DeliveryConditionWriter{Cell: mgr.GetClient(), Refusals: refusals, Interval: 200 * time.Millisecond})).To(Succeed())
	testenv.RunManager(mgr)
})

func startCentral(scheme *runtime.Scheme) *rest.Config {
	c, cfg := testenv.Start(scheme)
	central = c
	testenv.CellClusterRole(context.Background(), c)
	testenv.CreateCellNamespaces(context.Background(), c, testenv.CellClusterRoleName)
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

// registeredPrincipal returns a config of central as the principal of
// pool's cell ("cell-<pool>", made by testenv.CreatePlaceablePool),
// registered as its broker registers it. The suite runs no CellReconciler
// and its brokers run no registration loop: the specs here are about
// delivery and reflection, which central scopes to a registered cell.
func registeredPrincipal(ctx context.Context, pool string) *rest.Config {
	cfg, _ := testenv.CellPrincipal(ctx, "cell-"+pool)
	cc := &computev1alpha1.ComputeCell{}
	Expect(central.Get(ctx, client.ObjectKey{Name: "cell-" + pool}, cc)).To(Succeed())
	testenv.RegisterCell(ctx, central, cc, "identity-"+pool)
	return cfg
}
