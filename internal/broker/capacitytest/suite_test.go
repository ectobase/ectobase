// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package capacitytest_test runs the broker's capacity reporter alone,
// against a central and a pool cluster. Specs create Hosts, Leases and
// instance copies directly in the pool cluster; no broker reconciler runs, so
// nothing deletes copies that have no central original.
package capacitytest_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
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

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()

	c, centralCfg := testenv.Start(scheme)
	central = c
	Expect(central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	})).To(Succeed())
	Expect(central.Create(ctx, &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: reportedPool}})).To(Succeed())

	p, poolCfg := testenv.StartPool(scheme)
	pool = p
	Expect(pool.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultHostLeaseNamespace}})).To(Succeed())

	mgr, err := ctrl.NewManager(poolCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	centralCluster, err := broker.NewCentralCluster(centralCfg, scheme, []string{reportedPool})
	Expect(err).NotTo(HaveOccurred())
	Expect(mgr.Add(centralCluster)).To(Succeed())
	Expect((&broker.CapacityReporter{
		Central:        centralCluster.GetClient(),
		Pool:           mgr.GetClient(),
		Pools:          sets.New(reportedPool),
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
	}).SetupWithManager(mgr, centralCluster)).To(Succeed())
	testenv.RunManager(mgr)
})
