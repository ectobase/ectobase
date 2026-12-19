// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the cell's heartbeat", func() {
	// heartbeatCell makes cell name with what the CellReconciler makes for
	// it (its principal, its Lease and the Role that lets the principal
	// renew only that Lease), and returns a kube client of central as the
	// principal whose REST mapping knows coordination.k8s.io only: a
	// heartbeat through it can never reach central's ectobase API.
	heartbeatCell := func(ctx context.Context, name string) client.Client {
		testenv.CreateCellNamespaces(ctx, central, testenv.CellClusterRoleName)
		cc, _ := testenv.CreateCell(ctx, central, name, "pool-"+name, nil)
		for _, obj := range cell.Objects(cc) {
			Expect(central.Create(ctx, obj)).To(Succeed())
		}
		cfg, _ := testenv.CellPrincipal(ctx, name)
		mapper := meta.NewDefaultRESTMapper(nil)
		mapper.Add(coordinationv1.SchemeGroupVersion.WithKind("Lease"), meta.RESTScopeNamespace)
		c, err := client.New(cfg, client.Options{Scheme: scheme, Mapper: mapper})
		Expect(err).NotTo(HaveOccurred())
		return c
	}
	lease := func(ctx context.Context, name string) *coordinationv1.Lease {
		l := &coordinationv1.Lease{}
		Expect(central.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(name)}, l)).To(Succeed())
		return l
	}
	run := func(h *broker.Heartbeat) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			Expect(h.Start(ctx)).To(Succeed())
		}()
		DeferCleanup(func() { cancel(); <-done })
	}

	It("renews the cell's Lease as its CellIdentity, with only get/update/patch, through no ectobase API", func(ctx SpecContext) {
		kube := heartbeatCell(ctx, "cell-hb1")
		h := &broker.Heartbeat{Kube: kube, Cell: "cell-hb1", Duration: 2 * time.Second,
			Holder: func() (types.UID, bool) { return "identity-1", true }}
		Expect(h.NeedLeaderElection()).To(BeTrue())
		run(h)
		var first metav1.MicroTime
		Eventually(func(g Gomega) {
			l := lease(ctx, "cell-hb1")
			g.Expect(l.Spec.HolderIdentity).To(HaveValue(Equal("identity-1")))
			g.Expect(l.Spec.LeaseDurationSeconds).To(HaveValue(BeEquivalentTo(2)))
			g.Expect(l.Spec.RenewTime).NotTo(BeNil())
			first = *l.Spec.RenewTime
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(lease(ctx, "cell-hb1").Spec.RenewTime.After(first.Time)).To(BeTrue())
		}).WithTimeout(5*time.Second).Should(Succeed(), "renewed every quarter of its duration")
	})

	It("renews nothing while unregistered", func(ctx SpecContext) {
		kube := heartbeatCell(ctx, "cell-hb2")
		h := &broker.Heartbeat{Kube: kube, Cell: "cell-hb2", Duration: 2 * time.Second,
			Holder: func() (types.UID, bool) { return "identity-2", false }}
		run(h)
		Consistently(func(g Gomega) {
			l := lease(ctx, "cell-hb2")
			g.Expect(l.Spec.HolderIdentity).To(BeNil())
			g.Expect(l.Spec.RenewTime).To(BeNil())
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})
})
