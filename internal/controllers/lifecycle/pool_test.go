// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("pool loss", func() {
	// newPool creates a MachinePool named after the spec's namespace.
	newPool := func() string {
		p := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: ns.Name}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		return p.Name
	}
	lost := func(g Gomega, pool string) bool {
		p := &computev1alpha1.MachinePool{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: pool}, p)).To(Succeed())
		return meta.IsStatusConditionTrue(p.Status.Conditions, computev1alpha1.ConditionLost)
	}

	It("keeps a pool whose broker renews its Lease, declares it Lost once the renewals stop, and recovers what ran there", func() {
		pool := newPool()
		renewer := &broker.PoolLeaseRenewer{
			Central: k8sClient, Pools: sets.New(pool), Namespace: runtimev1alpha1.DefaultPoolLeaseNamespace, Duration: 2 * time.Second,
		}
		rctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			Expect(renewer.Start(rctx)).To(Succeed())
		}()
		DeferCleanup(func() {
			stop()
			<-done
		})
		Eventually(func(g Gomega) {
			lease := &coordinationv1.Lease{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultPoolLeaseNamespace, Name: "pool-" + pool}, lease)).To(Succeed())
			g.Expect(*lease.Spec.LeaseDurationSeconds).To(Equal(int32(2)))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(lost(g, pool)).To(BeFalse()) }).WithTimeout(3 * poolGrace).Should(Succeed())

		By("placing a Machine's epoch 1 on the pool, as the scheduler does")
		m := newMachine("small")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		place := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithPoolRef(runtimeac.LocalObjectReference().WithName(pool)))
		Expect(k8sClient.Apply(ctx, place, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())

		By("stopping the broker's renewals")
		stop()
		<-done
		Eventually(func(g Gomega) { g.Expect(lost(g, pool)).To(BeTrue()) }).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonPoolLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("declares nothing Lost before it has watched for a whole grace period", func() {
		pool := newPool()
		lease := coordinationv1ac.Lease("pool-"+pool, frozenLeases).WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(broker.FieldManager).WithLeaseDurationSeconds(5).
			WithRenewTime(metav1.NewMicroTime(time.Now().Add(-time.Hour))))
		Expect(k8sClient.Apply(ctx, lease, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())

		started := time.Now()
		now := started
		r := &lifecycle.PoolReconciler{Client: k8sClient, LeaseNamespace: frozenLeases, Grace: time.Minute, Now: func() time.Time { return now }}
		lifecycle.StartWatching(r, started)

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: pool}})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Minute), "frozen for the whole grace period after it started")
		Expect(lost(Default, pool)).To(BeFalse(), "a restarted central does not take its own downtime for pool loss")

		now = started.Add(time.Minute)
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: pool}})
		Expect(err).NotTo(HaveOccurred())
		Expect(lost(Default, pool)).To(BeTrue())
	})
})
