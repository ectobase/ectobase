// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	lost := func(ctx context.Context, name string) func() bool {
		return func() bool {
			p := &computev1alpha1.ComputeCell{}
			Expect(central.Get(ctx, client.ObjectKey{Name: name}, p)).To(Succeed())
			return meta.IsStatusConditionTrue(p.Status.Conditions, computev1alpha1.ConditionLost)
		}
	}

	It("makes a cell's objects, holds its finalizer and turns Connected with the registered holder only", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-c1")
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
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionUnknown), "a renewTime first seen: observing")
		renew(ctx, "cell-c1", "identity-1", 2)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionTrue), "a renewal seen")
		Eventually(condition(ctx, cc, computev1alpha1.ConditionRegistered)).Should(Equal(metav1.ConditionTrue))
	})

	It("declares the cell Lost when the heartbeat stays expired for the cell grace", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-c2")
		register(ctx, cc, "identity-2")
		// Renewed until a renewal is seen (two renewals in a row may reach
		// the cache as one, a renewTime first seen), then once for 1 s, then
		// silence.
		Eventually(func() metav1.ConditionStatus {
			renew(ctx, "cell-c2", "identity-2", 10)
			return condition(ctx, cc, computev1alpha1.ConditionConnected)()
		}).WithPolling(time.Second).Should(Equal(metav1.ConditionTrue))
		renew(ctx, "cell-c2", "identity-2", 1)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionFalse), "a transition: it expired")
		Eventually(lost(ctx, cc.Name), "20s").Should(BeTrue())
		Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
		Expect(meta.FindStatusCondition(cc.Status.Conditions, computev1alpha1.ConditionLost).Reason).To(Equal(computev1alpha1.ReasonHeartbeatLost))
		id := computev1alpha1.LossID(cc)
		Expect(id).NotTo(BeEmpty(), "Lost names its loss")
		lease := &coordinationv1.Lease{}
		Expect(central.Get(ctx, types.NamespacedName{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)}, lease)).To(Succeed())
		Expect(lease.Annotations).To(HaveKeyWithValue(computev1alpha1.AnnotationCellLost, id), "Lost projects the Lease's loss marker")
	})

	It("keeps a cell whose clock lags far behind, as long as it renews", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-c3")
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
		Consistently(lost(ctx, cc.Name)).WithTimeout(3 * (time.Second + cellGrace)).Should(BeFalse())

		By("stopping the renewals")
		stop()
		<-done
		Eventually(lost(ctx, cc.Name)).Should(BeTrue())
	})

	// direct is a CellReconciler of its own, at a clock the spec sets.
	direct := func(c client.Client, now *time.Time) *cell.Reconciler {
		return &cell.Reconciler{Client: c, APIReader: central, CellGrace: time.Minute, Now: func() time.Time { return *now }}
	}

	It("declares nothing Lost before a whole Lease duration plus grace has passed since it first saw the Lease", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-c4")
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
		Expect(lost(ctx, cc.Name)()).To(BeFalse(), "a restarted central does not take its own downtime for a loss")

		now = started.Add(89 * time.Second)
		Expect(reconcile().RequeueAfter).To(Equal(time.Second), "looks again at the Lease's duration plus grace, with no event to wait for")
		Expect(lost(ctx, cc.Name)()).To(BeFalse())

		now = started.Add(90 * time.Second)
		reconcile()
		Expect(lost(ctx, cc.Name)()).To(BeTrue(), "unrenewed for a whole duration plus grace since it was first seen")
	})

	It("writes the conditions only on the cell as it read it; Lost follows the loss marker", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-c5")
		register(ctx, cc, "identity-5")
		testenv.RenewCellLease(ctx, central, "cell-c5", "identity-5", 30, time.Now())
		read := &computev1alpha1.ComputeCell{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), read)).To(Succeed())
			g.Expect(read.Finalizers).To(ContainElement(computev1alpha1.FinalizerCellProtection))
		}).Should(Succeed())

		By("an operator changing the cell's status after the reconciler read it")
		clear := computeac.ComputeCell(cc.Name).WithStatus(computeac.ComputeCellStatus().WithConditions(metav1ac.Condition().
			WithType(computev1alpha1.ConditionLost).WithStatus(metav1.ConditionFalse).WithReason("Returned").
			WithMessage("back in service").WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, clear, client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())

		started := time.Now()
		now := started
		r := direct(staleCell{Client: central, cell: read}, &now)
		for _, at := range []time.Duration{0, 90 * time.Second} {
			now = started.Add(at)
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
			Expect(err).NotTo(HaveOccurred(), "a cell changed since it was read is looked at again on its change")
		}
		// The stale write lost; the loss marker the pass wrote on the Lease
		// decides, and Lost is projected from it by the next pass on the cell
		// as it is.
		lease := &coordinationv1.Lease{}
		Expect(central.Get(ctx, types.NamespacedName{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)}, lease)).To(Succeed())
		id := lease.Annotations[computev1alpha1.AnnotationCellLost]
		Expect(id).NotTo(BeEmpty())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
			g.Expect(computev1alpha1.LossID(cc)).To(Equal(id))
		}).Should(Succeed())
	})
})

// staleCell reads the ComputeCell cell as it was read before it changed.
type staleCell struct {
	client.Client
	cell *computev1alpha1.ComputeCell
}

func (c staleCell) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if p, ok := obj.(*computev1alpha1.ComputeCell); ok && key.Name == c.cell.Name {
		c.cell.DeepCopyInto(p)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

var _ = Describe("HealthReported", func() {
	It("turns HealthReported False when the sequence stops", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-h1")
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
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported)).Should(Equal(metav1.ConditionUnknown), "first seen: observing")
		report(2)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported)).Should(Equal(metav1.ConditionTrue))
		Consistently(condition(ctx, cc, computev1alpha1.ConditionHealthReported), "500ms").Should(Equal(metav1.ConditionTrue))
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported), "10s").Should(Equal(metav1.ConditionFalse), "the sequence stopped")
		report(3)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported)).Should(Equal(metav1.ConditionTrue), "progress again")
	})
})

var _ = Describe("a CellReconciler that starts observing", func() {
	// After a restart or a leadership change the reconciler has seen no
	// renewal and no report advance: a stale Lease (renewed once, long ago)
	// and a stale sequence are no evidence of a live cell. A new cell is
	// first seen alike.
	It("leaves a cell with a stale Lease and a stale sequence unplaceable", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-o1")
		register(ctx, cc, "identity-o1")
		renew(ctx, "cell-o1", "identity-o1", 60)
		Eventually(func() error {
			if err := central.Get(ctx, client.ObjectKeyFromObject(cc), cc); err != nil {
				return err
			}
			cc.Status.Health = &computev1alpha1.CellHealth{Sequence: 7, ReportedAt: metav1.Now()}
			meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionTrue, Reason: "Test"})
			return central.Status().Update(ctx, cc)
		}).Should(Succeed())
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionUnknown))
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported)).Should(Equal(metav1.ConditionUnknown))
		Consistently(func() bool {
			got := &computev1alpha1.ComputeCell{}
			Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), got)).To(Succeed())
			ok, _ := cell.Placeable(got)
			return ok
		}, "2s").Should(BeFalse())
		Eventually(condition(ctx, cc, computev1alpha1.ConditionHealthReported), "10s").Should(Equal(metav1.ConditionFalse), "the sequence did not advance")
	})
})

var _ = Describe("a recreated cell", func() {
	// Nothing carries over: a per-cell object left behind by an earlier cell of
	// the same name is replaced, and its certificate is of another UID.
	It("gets a new Lease and other rights even when the earlier ones survived", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-x1")
		lease := &coordinationv1.Lease{}
		key := types.NamespacedName{Namespace: "ectobase-cells", Name: "cell-cell-x1"}
		Eventually(func() error { return central.Get(ctx, key, lease) }).Should(Succeed())
		oldUID := lease.UID
		Expect(lease.Labels["compute.ectobase.dev/cell-uid"]).To(Equal(string(cc.UID)))

		// The cell goes without its finalizer's cleanup (an operator forced
		// it): its objects stay behind. Deleted first, then stripped of its
		// finalizer: a live cell without it gets it back from the
		// reconciler, and its deletion would wait for retirement.
		Expect(central.Delete(ctx, cc)).To(Succeed())
		Eventually(func() error {
			if err := central.Get(ctx, client.ObjectKeyFromObject(cc), cc); err != nil {
				return err
			}
			cc.Finalizers = nil
			return central.Update(ctx, cc)
		}).Should(Succeed())
		Eventually(func() bool { return apierrors.IsNotFound(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)) }).Should(BeTrue())
		Expect(central.Get(ctx, key, lease)).To(Succeed())
		Expect(lease.UID).To(Equal(oldUID), "the earlier Lease survived")

		again := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-x1"},
			Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive}}
		Expect(central.Create(ctx, again)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key, lease)).To(Succeed())
			g.Expect(lease.UID).NotTo(Equal(oldUID))
			g.Expect(lease.Labels["compute.ectobase.dev/cell-uid"]).To(Equal(string(again.UID)))
			rb := &rbacv1.RoleBinding{}
			g.Expect(central.Get(ctx, types.NamespacedName{Namespace: "ectobase-cells", Name: cell.HeartbeatRoleName("cell-x1")}, rb)).To(Succeed())
			g.Expect(rb.Subjects).To(HaveExactElements(HaveField("Name", computev1alpha1.CellUserName(again))))
		}).Should(Succeed())
	})
})
