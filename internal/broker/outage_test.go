// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A central whose ectobase apiserver is down serves only Kubernetes' own
// groups, as a bare kube-apiserver does. The broker's main attaches the
// central cluster in the background for that reason (CentralAttacher) and
// renews the heartbeat Lease through a plain client from the start.
var _ = Describe("a broker whose central serves no ectobase API", func() {
	It("cannot attach central, and still renews its heartbeat Lease", func(ctx SpecContext) {
		env := &envtest.Environment{}
		cfg, err := env.Start()
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(env.Stop)

		_, err = broker.NewCentralCluster(cfg, scheme, "cell-"+servedPool, servedPool)
		Expect(err).To(HaveOccurred(), "the central cluster's cache needs runtime.ectobase.dev; this is why the broker attaches it in the background")

		start := time.Now()
		_, err = broker.AttachCentral(cfg, scheme, "cell-"+servedPool, servedPool, 10*time.Second)
		Expect(err).To(MatchError(ContainSubstring("central does not serve " + runtimev1alpha1.SchemeGroupVersion.String())))
		Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second), "a central that answers without the group is told apart at once")

		leases, err := client.New(cfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		Expect(leases.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: computev1alpha1.CellNamespace}})).To(Succeed())
		leaseName := computev1alpha1.CellLeaseName("cell-" + servedPool)
		Expect(leases.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: computev1alpha1.CellNamespace, Name: leaseName}})).To(Succeed())
		rctx, cancel := context.WithCancel(ctx)
		DeferCleanup(cancel)
		go func() {
			defer GinkgoRecover()
			Expect((&broker.Heartbeat{Kube: leases, Cell: "cell-" + servedPool, Duration: 4 * time.Second,
				Holder: func() (types.UID, bool) { return "identity", true }}).Start(rctx)).To(Succeed())
		}()
		Eventually(func(g Gomega) {
			var l coordinationv1.Lease
			g.Expect(leases.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: leaseName}, &l)).To(Succeed())
			g.Expect(l.Spec.RenewTime).NotTo(BeNil())
		}).Should(Succeed())
	})
})

// The broker's main adds the central cluster and the controllers that need
// it to a manager that has started already (CentralAttacher). This runs that
// path against the suite's central, with a cell and a pool of its own, so
// that the suite's broker plays no part.
var _ = Describe("a broker attaching central after its manager started", func() {
	const attachedPool = "pool-attached"

	It("delivers an instance placed on its pool", func(ctx SpecContext) {
		By("creating the pool in central")
		testenv.CreatePlaceablePool(ctx, central, attachedPool, map[string]string{"broker-test": attachedPool})
		status := computeac.MachinePool(attachedPool).WithStatus(computeac.MachinePoolStatus().WithClasses(
			computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(1000).WithAllocated(0)).WithNetworkProfiles(testenv.EvpnProfile()))
		Expect(central.Status().Apply(ctx, status, client.FieldOwner("test-pool"), client.ForceOwnership)).To(Succeed())

		By("starting the pool's cell and the broker's manager on it, without central")
		attachedPoolClient, cell := testenv.StartPool(scheme, attachedPool)
		mgr, err := ctrl.NewManager(cell.BrokerConfig(), ctrl.Options{
			Scheme:  scheme,
			Metrics: metricsserver.Options{BindAddress: "0"},
			// The suite's broker registered the controllers' names already.
			Controller: config.Controller{SkipNameValidation: new(true)},
		})
		Expect(err).NotTo(HaveOccurred())
		testenv.RunManager(mgr)
		Eventually(func() bool { return mgr.GetCache().WaitForCacheSync(ctx) }).Should(BeTrue())

		principal := registeredPrincipal(ctx, attachedPool)
		By("attaching central to the started manager")
		Expect(mgr.Add(&broker.CentralAttacher{
			Attach: func() (cluster.Cluster, error) {
				return broker.AttachCentral(principal, scheme, "cell-"+attachedPool, attachedPool, 10*time.Second)
			},
			Add: mgr.Add,
			Setup: func(c cluster.Cluster) error {
				return (&broker.Reconciler{
					Central:       c.GetClient(),
					CentralReader: c.GetAPIReader(),
					Pool:          mgr.GetClient(),
					PoolName:      attachedPool,
				}).SetupWithManager(mgr, c)
			},
			Interval: 100 * time.Millisecond,
		})).To(Succeed())

		By("placing an instance on the pool")
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "broker-attach-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, context.Background(), ns)
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "late"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef:     computev1alpha1.LocalObjectReference{Name: "small"},
				MachinePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": attachedPool}},
			},
		}
		Expect(central.Create(ctx, m)).To(Succeed())

		replica := &runtimev1alpha1.MachineInstance{}
		Eventually(attachedPoolClient.Get).WithArguments(ctx, client.ObjectKey{Namespace: ns.Name, Name: "late.e1"}, replica).Should(Succeed())
		Expect(replica.Spec.PoolRef.Name).To(Equal(attachedPool))
	})
})
