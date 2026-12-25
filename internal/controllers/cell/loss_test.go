// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/charttest"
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

	// passes runs r on cc at each of the times after started, and says when it declared
	// the loss, or -1.
	passes := func(ctx context.Context, r *cell.Reconciler, cc *computev1alpha1.ComputeCell, now *time.Time, started time.Time, at ...time.Duration) time.Duration {
		GinkgoHelper()
		for _, d := range at {
			*now = started.Add(d)
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
			Expect(err).NotTo(HaveOccurred())
			if leaseOf(ctx, cc.Name).Annotations[computev1alpha1.AnnotationCellLost] != "" {
				return d
			}
		}
		return -1
	}
	// overwrite writes a Lease as whoever has the cell's credential may.
	overwrite := func(ctx context.Context, name string, change func(*coordinationv1.LeaseSpec)) {
		GinkgoHelper()
		Eventually(func() error {
			l := leaseOf(ctx, name)
			change(&l.Spec)
			return central.Update(ctx, l)
		}).Should(Succeed())
	}
	// The longest duration trusted (2m) and the grace of direct (1m).
	const silentFor = 3 * time.Minute

	DescribeTable("is written as well once the registered cell stopped renewing and its Lease no longer shows that", func(ctx SpecContext, name string, change func(*coordinationv1.LeaseSpec)) {
		cc := newCell(ctx, name)
		register(ctx, cc, "identity-of-"+name)
		testenv.RenewCellLease(ctx, central, name, "identity-of-"+name, 30, time.Now())
		started := time.Now()
		now := started
		r := direct(central, &now)
		Expect(passes(ctx, r, cc, &now, started, 0)).To(Equal(time.Duration(-1)))

		By("one write into the Lease, and silence; what is written later is no renewal either")
		overwrite(ctx, name, change)
		Expect(passes(ctx, r, cc, &now, started, time.Second, 100*time.Second)).To(Equal(time.Duration(-1)))
		overwrite(ctx, name, func(s *coordinationv1.LeaseSpec) { s.HolderIdentity = ptr.To("and-another") })
		Expect(passes(ctx, r, cc, &now, started, 101*time.Second, silentFor, silentFor+time.Second)).To(Equal(silentFor+time.Second), "counted from when it was first seen like that")
		Expect(computev1alpha1.LossID(cellOf(ctx, name))).NotTo(BeEmpty(), "an operator can speak for the cell")
	},
		Entry("another holder", "cell-s1", func(s *coordinationv1.LeaseSpec) { s.HolderIdentity = ptr.To("somebody") }),
		Entry("no holder", "cell-s2", func(s *coordinationv1.LeaseSpec) { s.HolderIdentity = nil }),
		Entry("no renewal", "cell-s3", func(s *coordinationv1.LeaseSpec) { s.RenewTime = nil }),
		Entry("no duration", "cell-s4", func(s *coordinationv1.LeaseSpec) { s.LeaseDurationSeconds = nil }),
	)

	// longHolder makes the cell's Lease as large as etcd takes it: central's mark has no
	// room beside it.
	longHolder := func(ctx context.Context, name string) {
		GinkgoHelper()
		fits := func(size int) bool {
			l := leaseOf(ctx, name)
			l.Spec.HolderIdentity = ptr.To(strings.Repeat("x", size))
			err := central.Update(ctx, l)
			if err != nil {
				Expect(err.Error()).To(ContainSubstring("too large"))
			}
			return err == nil
		}
		low, high := 1<<20, 2<<20
		Expect(fits(low)).To(BeTrue())
		for high-low > 16 {
			if mid := (low + high) / 2; fits(mid) {
				low = mid
			} else {
				high = mid
			}
		}
	}

	// manyManagers gives the Lease so many managed fields that an update which keeps them
	// takes longer than kube-apiserver gives a request.
	manyManagers := func(ctx context.Context, name string) {
		GinkgoHelper()
		l := leaseOf(ctx, name)
		for i := range 6000 {
			l.ManagedFields = append(l.ManagedFields, metav1.ManagedFieldsEntry{Manager: strconv.Itoa(i), Operation: metav1.ManagedFieldsOperationApply,
				APIVersion: "coordination.k8s.io/v1", FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:spec":{"f:holderIdentity":{}}}`)})
		}
		Expect(central.Update(ctx, l)).To(Succeed())
		Expect(len(leaseOf(ctx, name).ManagedFields)).To(BeNumerically(">=", 6000))
	}

	DescribeTable("is written whatever the cell filled the Lease with", func(ctx SpecContext, name string, fill func(context.Context, string)) {
		cc := newCell(ctx, name)
		register(ctx, cc, "identity-of-"+name)
		testenv.RenewCellLease(ctx, central, name, "identity-of-"+name, 30, time.Now())
		Eventually(func() string {
			return leaseOf(ctx, name).Annotations[computev1alpha1.AnnotationCellLeaseDurationMax]
		}).ShouldNot(BeEmpty())
		fill(ctx, name)
		started := time.Now()
		now := started
		Expect(passes(ctx, direct(central, &now), cc, &now, started, 0, silentFor)).To(Equal(silentFor))
		id := leaseOf(ctx, name).Annotations[computev1alpha1.AnnotationCellLost]
		got := cellOf(ctx, name)
		Expect(computev1alpha1.LossID(got)).To(Equal(id))
		Expect(len(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionLost).Message)).To(BeNumerically("<", 1024), "it quotes little of what the cell wrote")

		By("the cell renewing again: it is heard, and stays Lost until an operator readmits it")
		renewals := testenv.StartCellHeartbeat(ctx, central, name, "identity-of-"+name, 4)
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionTrue))
		Expect(computev1alpha1.LossID(cellOf(ctx, name))).To(Equal(id))
		testenv.AnnotateCell(ctx, central, cc, computev1alpha1.AnnotationReadmit, id)
		Eventually(func() string { return computev1alpha1.LossID(cellOf(ctx, name)) }).Should(BeEmpty())
		l := leaseOf(ctx, name)
		Expect(l.Annotations).To(HaveKeyWithValue(computev1alpha1.AnnotationCellReadmitted, id))
		Expect(l.Annotations).To(HaveKey(computev1alpha1.AnnotationCellLeaseDurationMax))
		renewals()
	},
		Entry("a holder that leaves no room", "cell-f1", longHolder),
		Entry("the managed fields of thousands of names", "cell-f2", manyManagers),
	)

	It("is written for no cell that has yet to renew before a silent one would be lost", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-s5")
		register(ctx, cc, "identity-s5")
		testenv.RenewCellLease(ctx, central, "cell-s5", "identity-s5", 30, time.Now())
		started := time.Now()
		now := started
		r := direct(central, &now)
		Expect(passes(ctx, r, cc, &now, started, 0, 80*time.Second)).To(Equal(time.Duration(-1)))

		By("registering again: the Lease still has the earlier identity in it")
		register(ctx, cc, "identity-s5-again")
		again := 81 * time.Second
		Expect(passes(ctx, r, cc, &now, started, again, again+silentFor-time.Second)).To(Equal(time.Duration(-1)))

		By("another central taking over then: it has seen nothing yet")
		next := direct(central, &now)
		over := again + silentFor
		Expect(passes(ctx, next, cc, &now, started, over, over+silentFor-time.Second)).To(Equal(time.Duration(-1)))

		By("the first renewal of the new identity: from then on it counts like any")
		testenv.RenewCellLease(ctx, central, "cell-s5", "identity-s5-again", 30, time.Now())
		renewed := over + silentFor
		Expect(passes(ctx, next, cc, &now, started, renewed, renewed+89*time.Second, renewed+90*time.Second)).To(Equal(renewed + 90*time.Second))
	})

	It("is written for no cell that is not registered", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-s6")
		Eventually(func() error {
			return central.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName("cell-s6")}, &coordinationv1.Lease{})
		}).Should(Succeed())
		started := time.Now()
		now := started
		Expect(passes(ctx, direct(central, &now), cc, &now, started, 0, time.Hour)).To(Equal(time.Duration(-1)))
	})

	It("cannot be removed by the cell itself, whose renewals go on", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-s7")
		register(ctx, cc, "identity-s7")
		for _, obj := range charttest.Render(GinkgoTB(), filepath.Join("..", "..", "..", "deploy", "helm", "ectobase"), "--show-only", "templates/cells.yaml") {
			if strings.HasPrefix(obj.GetKind(), "ValidatingAdmissionPolicy") {
				Expect(central.Create(ctx, obj)).To(Succeed())
				DeferCleanup(central.Delete, obj)
			}
		}
		asCell, err := client.New(testenv.ReconciledCellPrincipal(ctx, central, "cell-s7"), client.Options{Scheme: testenv.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		patch := func(metadata string) error {
			l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName("cell-s7")}}
			return asCell.Patch(ctx, l, client.RawPatch(types.MergePatchType, []byte(`{"metadata":`+metadata+`}`)))
		}
		refused := func(g Gomega, err error, what string) {
			g.Expect(err).To(Satisfy(apierrors.IsForbidden), what)
			g.Expect(err.Error()).To(ContainSubstring("changes no annotation, label, owner or finalizer"), what)
		}
		n := 0
		Eventually(func(g Gomega) {
			n++ // one that went through changes nothing the next time, and is allowed then
			refused(g, patch(fmt.Sprintf(`{"annotations":{"probe":"%d"}}`, n)), "the policy is in force")
		}).WithTimeout(time.Minute).Should(Succeed())

		mark(ctx, "cell-s7", "loss-s7", time.Now())
		Eventually(func() string { return computev1alpha1.LossID(cellOf(ctx, "cell-s7")) }).Should(Equal("loss-s7"))
		lost, readmitted := computev1alpha1.AnnotationCellLost, computev1alpha1.AnnotationCellReadmitted
		for what, metadata := range map[string]string{
			"the mark":         `{"annotations":{"` + lost + `":null}}`,
			"another loss":     `{"annotations":{"` + lost + `":"loss-x"}}`,
			"every annotation": `{"annotations":null}`,
			"a readmission":    `{"annotations":{"` + readmitted + `":"loss-s7"}}`,
			"the labels":       `{"labels":null}`,
			"the owner":        `{"ownerReferences":null}`,
			"a finalizer":      `{"finalizers":["example.org/stays"]}`,
		} {
			refused(Default, patch(metadata), what)
		}
		l := leaseOf(ctx, "cell-s7")
		err = asCell.Patch(ctx, l, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"holderIdentity":"`+strings.Repeat("x", 129)+`"}}`)))
		Expect(err).To(Satisfy(apierrors.IsForbidden), "a holder that leaves no room on the Lease")
		Expect(err.Error()).To(ContainSubstring("at most 128 characters"))

		By("the broker's own heartbeat")
		before := leaseOf(ctx, "cell-s7")
		hctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			hb := &broker.Heartbeat{Kube: asCell, Cell: "cell-s7", Duration: time.Second, Holder: func() (types.UID, bool) { return "identity-s7", true }}
			Expect(hb.Start(hctx)).To(Succeed())
		}()
		DeferCleanup(func() {
			stop()
			<-done
		})
		Eventually(condition(ctx, cc, computev1alpha1.ConditionConnected)).Should(Equal(metav1.ConditionTrue))
		after := leaseOf(ctx, "cell-s7")
		Expect(after.Spec.HolderIdentity).To(Equal(ptr.To("identity-s7")))
		Expect(after.Annotations).To(Equal(before.Annotations))
		Expect(computev1alpha1.LossID(cellOf(ctx, "cell-s7"))).To(Equal("loss-s7"), "a renewal is no readmission")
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
