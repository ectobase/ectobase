// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the broker's contact with central", Serial, func() {
	key := client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseBrokerCentral}
	// renewals counts the renewals of the Lease from now on.
	renewals := func(ctx context.Context) func() int {
		n, last := 0, time.Time{}
		return func() int {
			l := &coordinationv1.Lease{}
			err := pool.Get(ctx, key, l)
			if apierrors.IsNotFound(err) {
				return n
			}
			Expect(err).NotTo(HaveOccurred())
			if !l.Spec.RenewTime.Time.Equal(last) {
				n, last = n+1, l.Spec.RenewTime.Time
			}
			return n
		}
	}
	run := func(ctx context.Context, central *rest.Config, holder func() (types.UID, bool)) {
		reader, err := client.New(central, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		cell, err := client.New(poolBroker, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		rctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			Expect((&broker.Contact{Central: reader, CellName: servedCell, Cell: cell, Duration: 2 * time.Second, Holder: holder}).Start(rctx)).To(Succeed())
		}()
		DeferCleanup(func(ctx context.Context) {
			cancel()
			<-done
			Expect(client.IgnoreNotFound(pool.Delete(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}))).To(Succeed())
		})
	}
	registered := func() (types.UID, bool) { return "identity", true }

	It("is renewed in the cell while central's ectobase API answers, and only then", func(ctx SpecContext) {
		link := &testenv.Link{}
		cfg := rest.CopyConfig(registeredPrincipal(ctx, servedCell))
		cfg.Wrap(link.Wrap)
		run(ctx, cfg, registered)
		seen := renewals(ctx)
		Eventually(seen).Should(BeNumerically(">=", 3))
		l := &coordinationv1.Lease{}
		Expect(pool.Get(ctx, key, l)).To(Succeed())
		Expect(l.Spec.LeaseDurationSeconds).To(HaveValue(BeEquivalentTo(2)))
		Expect(l.Spec.HolderIdentity).To(HaveValue(Equal("identity")))

		link.Cut()
		time.Sleep(time.Second) // what was under way
		n := seen()
		Consistently(seen).WithTimeout(3 * time.Second).Should(Equal(n))
		link.Join()
		Eventually(seen).Should(BeNumerically(">", n+1))
	})

	It("is not renewed while central refuses the cell", func(ctx SpecContext) {
		run(ctx, testenv.CellPrincipal(ctx, otherCell), registered)
		Consistently(renewals(ctx)).WithTimeout(2 * time.Second).Should(BeZero())
	})

	It("is not renewed before the cell is registered", func(ctx SpecContext) {
		run(ctx, registeredPrincipal(ctx, servedCell), func() (types.UID, bool) { return "", false })
		Consistently(renewals(ctx)).WithTimeout(2 * time.Second).Should(BeZero())
	})
})
