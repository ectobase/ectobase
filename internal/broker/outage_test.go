// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/ectobase/ectobase/internal/broker"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A central whose ectobase apiserver is down serves only Kubernetes' own
// groups, as a bare kube-apiserver does. The broker's main attaches the
// central cluster in the background for that reason (CentralAttacher) and
// renews the pool Leases through a plain client from the start.
var _ = Describe("a broker whose central serves no ectobase API", func() {
	It("cannot attach central, and still renews its pools' Leases", func(ctx SpecContext) {
		env := &envtest.Environment{}
		cfg, err := env.Start()
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(env.Stop)

		_, err = broker.NewCentralCluster(cfg, scheme, []string{servedPool})
		Expect(err).To(HaveOccurred(), "the central cluster's cache needs runtime.ectobase.dev; this is why the broker attaches it in the background")

		leases, err := client.New(cfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		Expect(leases.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ectobase-system"}})).To(Succeed())
		rctx, cancel := context.WithCancel(ctx)
		DeferCleanup(cancel)
		go func() {
			defer GinkgoRecover()
			Expect((&broker.PoolLeaseRenewer{Central: leases, Pools: sets.New(servedPool), Namespace: "ectobase-system", Duration: 4 * time.Second}).Start(rctx)).To(Succeed())
		}()
		Eventually(func(g Gomega) {
			var l coordinationv1.Lease
			g.Expect(leases.Get(ctx, client.ObjectKey{Namespace: "ectobase-system", Name: "pool-" + servedPool}, &l)).To(Succeed())
			g.Expect(l.Spec.RenewTime).NotTo(BeNil())
		}).Should(Succeed())
	})
})
