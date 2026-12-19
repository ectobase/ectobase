// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the CellReconciler", func() {
	lost := func(ctx context.Context, pool string) func() bool {
		return func() bool {
			p := &computev1alpha1.MachinePool{}
			Expect(central.Get(ctx, client.ObjectKey{Name: pool}, p)).To(Succeed())
			return meta.IsStatusConditionTrue(p.Status.Conditions, computev1alpha1.ConditionLost)
		}
	}

	It("makes a cell's objects, holds its finalizer and turns Connected with the registered holder only", func(ctx SpecContext) {
		cc, _ := newCell(ctx, "cell-c1", "pool-c1")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
			g.Expect(cc.Finalizers).To(ContainElement(computev1alpha1.FinalizerCellProtection))
			g.Expect(central.Get(ctx, types.NamespacedName{Namespace: "ectobase-cells", Name: "cell-cell-c1"}, &coordinationv1.Lease{})).To(Succeed())
		}).Should(Succeed())
		Eventually(condition(ctx, cc, computev1alpha1.ConditionRegistered)).Should(Equal(metav1.ConditionFalse), "not registered yet")
		register(ctx, cc, "identity-1")

		renew(ctx, "cell-c1", "someone-else", 2) // holder ≠ registered: does not count
		Consistently(condition(ctx, cc, computev1alpha1.ConditionConnected), "3s").ShouldNot(Equal(metav1.ConditionTrue))
		renew(ctx, "cell-c1", "identity-1", 2)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionTrue))
		Eventually(condition(ctx, cc, computev1alpha1.ConditionRegistered)).Should(Equal(metav1.ConditionTrue))
	})

	It("declares the pool Lost when the heartbeat stays expired for the pool grace (interim until plan C)", func(ctx SpecContext) {
		cc, mp := newCell(ctx, "cell-c2", "pool-c2")
		register(ctx, cc, "identity-2")
		renew(ctx, "cell-c2", "identity-2", 1) // 1 s Lease, then silence
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionFalse))
		Eventually(lost(ctx, mp.Name), "20s").Should(BeTrue())
		Expect(central.Get(ctx, client.ObjectKeyFromObject(mp), mp)).To(Succeed())
		Expect(meta.FindStatusCondition(mp.Status.Conditions, computev1alpha1.ConditionLost).Reason).To(Equal(computev1alpha1.ReasonHeartbeatLost))
	})

	It("keeps a pool whose cell's clock lags far behind, as long as it renews", func(ctx SpecContext) {
		cc, mp := newCell(ctx, "cell-c3", "pool-c3")
		register(ctx, cc, "identity-3")
		// Renewed every 200ms for a second each, by a clock three hours
		// behind: every renewTime is long past by the local clock.
		rctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			for rctx.Err() == nil {
				testenv.RenewCellLease(ctx, central, "cell-c3", "identity-3", 1, time.Now().Add(-3*time.Hour))
				select {
				case <-rctx.Done():
				case <-time.After(200 * time.Millisecond):
				}
			}
		}()
		DeferCleanup(func() {
			stop()
			<-done
		})
		Consistently(lost(ctx, mp.Name)).WithTimeout(3 * (time.Second + poolGrace)).Should(BeFalse())

		By("stopping the renewals")
		stop()
		<-done
		Eventually(lost(ctx, mp.Name)).Should(BeTrue())
	})

	// direct is a CellReconciler of its own, at a clock the spec sets.
	direct := func(c client.Client, now *time.Time) *cell.Reconciler {
		return &cell.Reconciler{Client: c, APIReader: central, ClusterRole: clusterRole, PoolGrace: time.Minute, Now: func() time.Time { return *now }}
	}

	It("declares nothing Lost before a whole Lease duration plus grace has passed since it first saw the Lease", func(ctx SpecContext) {
		cc, mp := newCell(ctx, "cell-c4", "pool-c4")
		register(ctx, cc, "identity-4")
		// Renewed an hour ago by the local clock, for 30 s: by the renewTime
		// alone it would be long lost (and the suite's reconciler, which
		// first sees it now, declares nothing within this spec).
		testenv.RenewCellLease(ctx, central, "cell-c4", "identity-4", 30, time.Now().Add(-time.Hour))

		started := time.Now()
		now := started
		r := direct(central, &now)
		reconcile := func() ctrl.Result {
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		Expect(reconcile().RequeueAfter).To(Equal(30*time.Second), "looks again when the Lease would expire")
		Expect(lost(ctx, mp.Name)()).To(BeFalse(), "a restarted central does not take its own downtime for a loss")

		now = started.Add(89 * time.Second)
		Expect(reconcile().RequeueAfter).To(Equal(time.Second), "looks again at the Lease's duration plus grace, with no event to wait for")
		Expect(lost(ctx, mp.Name)()).To(BeFalse())

		now = started.Add(90 * time.Second)
		reconcile()
		Expect(lost(ctx, mp.Name)()).To(BeTrue(), "unrenewed for a whole duration plus grace since it was first seen")
	})

	It("declares Lost only on the pool as it read it", func(ctx SpecContext) {
		cc, mp := newCell(ctx, "cell-c5", "pool-c5")
		register(ctx, cc, "identity-5")
		testenv.RenewCellLease(ctx, central, "cell-c5", "identity-5", 30, time.Now())
		read := &computev1alpha1.MachinePool{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(mp), read)).To(Succeed())

		By("an operator changing the pool's status after the reconciler read it")
		clear := computeac.MachinePool(mp.Name).WithStatus(computeac.MachinePoolStatus().WithConditions(metav1ac.Condition().
			WithType(computev1alpha1.ConditionLost).WithStatus(metav1.ConditionFalse).WithReason("Returned").
			WithMessage("back in service").WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, clear, client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())

		started := time.Now()
		now := started
		r := direct(stalePool{Client: central, pool: read}, &now)
		for _, at := range []time.Duration{0, 90 * time.Second} {
			now = started.Add(at)
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
			Expect(err).NotTo(HaveOccurred(), "a pool changed since it was read is looked at again on its change")
		}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(mp), mp)).To(Succeed())
		c := meta.FindStatusCondition(mp.Status.Conditions, computev1alpha1.ConditionLost)
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal("Returned"), "Lost was declared on a pool that changed since it was read")
	})
})

// stalePool reads the MachinePool pool as it was read before it changed.
type stalePool struct {
	client.Client
	pool *computev1alpha1.MachinePool
}

func (c stalePool) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if p, ok := obj.(*computev1alpha1.MachinePool); ok && key.Name == c.pool.Name {
		c.pool.DeepCopyInto(p)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

var _ = Describe("HealthReported", func() {
	It("turns HealthReported False when the sequence stops", func(ctx SpecContext) {
		cc, _ := newCell(ctx, "cell-h1", "pool-h1")
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported)).Should(Equal(metav1.ConditionFalse), "no report yet")
		report := func(seq int64) {
			Eventually(func() error {
				if err := central.Get(ctx, client.ObjectKeyFromObject(cc), cc); err != nil {
					return err
				}
				cc.Status.Health = &computev1alpha1.CellHealth{Sequence: seq, ReportedAt: metav1.Now()}
				return central.Status().Update(ctx, cc)
			}).Should(Succeed())
		}
		report(1)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported)).Should(Equal(metav1.ConditionTrue))
		report(2)
		Consistently(condition(ctx, cc, computev1alpha1.ConditionHealthReported), "2s").Should(Equal(metav1.ConditionTrue))
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported), "10s").Should(Equal(metav1.ConditionFalse), "the sequence stopped")
		report(3)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported)).Should(Equal(metav1.ConditionTrue), "progress again")
	})
})
