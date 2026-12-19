// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package capacitytest_test runs the broker's capacity reporter alone,
// against a central and a pool's cell. Specs create Hosts, Leases and
// instance copies directly in the cell; no broker reconciler runs, so
// nothing deletes copies that have no central original.
package capacitytest_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// reportedPool is the pool the reporter serves.
const reportedPool = "pool-c"

var central, pool client.Client

func TestCapacityReporter(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "capacity reporter suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()

	c, _ := testenv.Start(scheme)
	central = c
	Expect(central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	})).To(Succeed())
	// The reporter runs as the registered principal of the pool's cell.
	testenv.CellClusterRole(ctx, central)
	testenv.CreateCellNamespaces(ctx, central, testenv.CellClusterRoleName)
	cc, _ := testenv.CreateCell(ctx, central, "cell-"+reportedPool, reportedPool, nil)
	principal, _ := testenv.CellPrincipal(ctx, cc.Name)
	testenv.RegisterCell(ctx, central, cc, "identity-"+reportedPool)

	p, cell := testenv.StartPool(scheme, reportedPool)
	pool = p

	mgr, err := ctrl.NewManager(cell.BrokerConfig(), ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		Cache: testenv.LeaseCache(runtimev1alpha1.DefaultHostLeaseNamespace)})
	Expect(err).NotTo(HaveOccurred())
	centralCluster, err := broker.NewCentralCluster(principal, scheme, cc.Name, reportedPool)
	Expect(err).NotTo(HaveOccurred())
	Expect(mgr.Add(centralCluster)).To(Succeed())
	Expect((&broker.CapacityReporter{
		Central:        centralCluster.GetClient(),
		Pool:           mgr.GetClient(),
		PoolName:       reportedPool,
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
		Config:         cellconfig.NewReader(mgr.GetClient()).Get,
	}).SetupWithManager(mgr, centralCluster)).To(Succeed())
	testenv.RunManager(mgr)
	// The first report comes from a reconcile, which waits for the
	// reporter's caches: a spec's Lease writes are then seen as they
	// happen, not only found at the start (a renewTime only found counts
	// for nothing, see liveness.Observer.Renewed).
	Eventually(func(g Gomega) {
		mp := &computev1alpha1.MachinePool{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
		g.Expect(mp.Status.Classes).NotTo(BeEmpty())
	}).Should(Succeed())
})
