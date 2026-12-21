// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// E3: the loss marker on the heartbeat Lease decides a cell's loss, Lost
// projects it, and only the operator's readmission of that loss removes
// it.
var _ = Describe("a cell's loss marker", func() {
	leaseOf := func(ctx context.Context, name string) *coordinationv1.Lease {
		l := &coordinationv1.Lease{}
		Expect(central.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(name)}, l)).To(Succeed())
		return l
	}
	cellOf := func(ctx context.Context, name string) *computev1alpha1.ComputeCell {
		cc := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: name}, cc)).To(Succeed())
		return cc
	}
	// mark writes the loss marker id on the cell's Lease, as the
	// CellReconciler declares a loss, without the Lost condition.
	mark := func(ctx context.Context, name, id string, at time.Time) {
		Eventually(func() error {
			l := leaseOf(ctx, name)
			if l.Annotations == nil {
				l.Annotations = map[string]string{}
			}
			l.Annotations[computev1alpha1.AnnotationCellLost] = id
			l.Annotations[computev1alpha1.AnnotationCellLostAt] = at.UTC().Format(time.RFC3339)
			return central.Update(ctx, l)
		}).Should(Succeed())
	}
	direct := func(c client.Client, now *time.Time) *cell.Reconciler {
		return &cell.Reconciler{Client: c, APIReader: c, CellGrace: time.Minute, Now: func() time.Time { return *now }}
	}

	It("carries the longest Lease duration central trusts, which the broker grants no longer than", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-l0")
		register(ctx, cc, "identity-l0")
		Eventually(func() string {
			return leaseOf(ctx, "cell-l0").Annotations[computev1alpha1.AnnotationCellLeaseDurationMax]
		}).Should(Equal("120"), "--cell-lease-duration-max, 2m by default, in seconds")

		By("someone changing it: central puts it back")
		Eventually(func() error {
			l := leaseOf(ctx, "cell-l0")
			l.Annotations[computev1alpha1.AnnotationCellLeaseDurationMax] = "3600"
			return central.Update(ctx, l)
		}).Should(Succeed())
		testenv.RenewCellLease(ctx, central, "cell-l0", "identity-l0", 30, time.Now())
		Eventually(func() string {
			return leaseOf(ctx, "cell-l0").Annotations[computev1alpha1.AnnotationCellLeaseDurationMax]
		}).Should(Equal("120"))
	})

	It("is written once the Lease stayed expired for the grace, and a renewal after it changes nothing", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-l1")
		register(ctx, cc, "identity-l1")
		testenv.RenewCellLease(ctx, central, "cell-l1", "identity-l1", 30, time.Now())
		started := time.Now()
		now := started
		r := direct(central, &now)
		reconcile := func() {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
			Expect(err).NotTo(HaveOccurred())
		}
		reconcile()
		now = started.Add(90 * time.Second)
		reconcile()
		id := leaseOf(ctx, "cell-l1").Annotations[computev1alpha1.AnnotationCellLost]
		Expect(id).To(MatchRegexp(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`), "the loss ID is a UUID")
		Expect(leaseOf(ctx, "cell-l1").Annotations[computev1alpha1.AnnotationCellLostAt]).NotTo(BeEmpty(), "the declaration's time, beside it")
		Expect(computev1alpha1.LossID(cellOf(ctx, "cell-l1"))).To(Equal(id))

		By("a renewal that commits after the marker")
		testenv.RenewCellLease(ctx, central, "cell-l1", "identity-l1", 30, time.Now())
		now = now.Add(time.Second)
		reconcile()
		Consistently(func(g Gomega) {
			g.Expect(leaseOf(ctx, "cell-l1").Annotations[computev1alpha1.AnnotationCellLost]).To(Equal(id), "the loss marker stays")
			g.Expect(computev1alpha1.LossID(cellOf(ctx, "cell-l1"))).To(Equal(id), "and the cell stays Lost from it")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("is not written when a renewal commits between the stale read and the write: the renewal wins", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-l2")
		register(ctx, cc, "identity-l2")
		testenv.RenewCellLease(ctx, central, "cell-l2", "identity-l2", 30, time.Now())
		stale := leaseOf(ctx, "cell-l2")
		started := time.Now()
		now := started
		r := direct(staleLease{Client: central, lease: stale}, &now)
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
		Expect(err).NotTo(HaveOccurred())

		By("the cell renewing after the reconciler read the Lease")
		testenv.RenewCellLease(ctx, central, "cell-l2", "identity-l2", 30, time.Now())
		now = started.Add(90 * time.Second)
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
		Expect(err).NotTo(HaveOccurred())
		Expect(leaseOf(ctx, "cell-l2").Annotations).NotTo(HaveKey(computev1alpha1.AnnotationCellLost), "the write conditional on the stale Lease lost")
		Expect(meta.IsStatusConditionTrue(cellOf(ctx, "cell-l2").Status.Conditions, computev1alpha1.ConditionLost)).To(BeFalse())

		By("the next pass reading the renewed Lease")
		fresh := direct(central, &now)
		_, err = fresh.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
		Expect(err).NotTo(HaveOccurred())
		Expect(leaseOf(ctx, "cell-l2").Annotations).NotTo(HaveKey(computev1alpha1.AnnotationCellLost), "a renewal seen anew is no loss")
	})

	It("projects Lost from the marker, and repairs a Lost that went missing", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-l3")
		register(ctx, cc, "identity-l3")
		at := time.Now().Add(-time.Hour).Truncate(time.Second)
		mark(ctx, "cell-l3", "loss-l3", at)
		check := func(g Gomega) {
			got := &computev1alpha1.ComputeCell{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), got)).To(Succeed())
			g.Expect(computev1alpha1.LossID(got)).To(Equal("loss-l3"))
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionLost)
			g.Expect(c.LastTransitionTime.Time.Equal(at)).To(BeTrue(), "Lost dates from the declaration: %s", c.LastTransitionTime)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonHeartbeatLost))
		}
		Eventually(check).Should(Succeed())

		By("Lost going missing, as a write that failed after the marker's")
		Eventually(func() error {
			got := cellOf(ctx, "cell-l3")
			meta.RemoveStatusCondition(&got.Status.Conditions, computev1alpha1.ConditionLost)
			return central.Status().Update(ctx, got)
		}).Should(Succeed())
		Eventually(check).Should(Succeed())
	})

	It("is removed only by the readmission of its own loss, which clears Lost", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-l4")
		register(ctx, cc, "identity-l4")
		mark(ctx, "cell-l4", "loss-new", time.Now())
		Eventually(func() string { return computev1alpha1.LossID(cellOf(ctx, "cell-l4")) }).Should(Equal("loss-new"))

		By("readmitting an earlier loss")
		testenv.AnnotateCell(ctx, central, cc, computev1alpha1.AnnotationReadmit, "loss-old")
		Consistently(func(g Gomega) {
			g.Expect(computev1alpha1.LossID(cellOf(ctx, "cell-l4"))).To(Equal("loss-new"))
			g.Expect(leaseOf(ctx, "cell-l4").Annotations[computev1alpha1.AnnotationCellLost]).To(Equal("loss-new"))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("readmitting the current loss")
		testenv.AnnotateCell(ctx, central, cc, computev1alpha1.AnnotationReadmit, "loss-new")
		Eventually(func(g Gomega) {
			g.Expect(meta.FindStatusCondition(cellOf(ctx, "cell-l4").Status.Conditions, computev1alpha1.ConditionLost)).To(BeNil())
			l := leaseOf(ctx, "cell-l4")
			g.Expect(l.Annotations).NotTo(HaveKey(computev1alpha1.AnnotationCellLost))
			g.Expect(l.Annotations).NotTo(HaveKey(computev1alpha1.AnnotationCellLostAt))
			g.Expect(l.Annotations).To(HaveKeyWithValue(computev1alpha1.AnnotationCellReadmitted, "loss-new"), "the broker's evidence of the readmission")
		}).Should(Succeed())
	})
})

// staleLease reads the cell's heartbeat Lease as lease, read earlier: a
// cache that lags behind a renewal. Writes go through.
type staleLease struct {
	client.Client
	lease *coordinationv1.Lease
}

func (c staleLease) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if l, ok := obj.(*coordinationv1.Lease); ok && key.Name == c.lease.Name && key.Namespace == c.lease.Namespace {
		c.lease.DeepCopyInto(l)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}
