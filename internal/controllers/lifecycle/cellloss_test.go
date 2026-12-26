// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// E4: a Lost cell's Machines wait for the operator. Nothing fences or
// advances a Machine placed on a cell its CellReconciler declared Lost, on
// the operator's recover annotation neither, until the operator confirms the exclusion of that loss on the
// ComputeCell; a confirmation of another loss confirms nothing. Readmission
// waits until no Machine whose current epoch is on the cell has a Fence in
// progress.
var _ = Describe("a Lost cell", func() {
	awaitingExclusion := func(m *computev1alpha1.Machine, loss string) func(g Gomega) {
		return func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion))
			g.Expect(c.Message).To(ContainSubstring(loss))
		}
	}
	held := func(m *computev1alpha1.Machine) func(g Gomega) {
		return func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
	}

	It("is declared by its heartbeat, and its Machine waits for the operator's confirmation of that loss", func() {
		cc := testenv.CreateCell(ctx, k8sClient, "cell-"+ns.Name, nil, hostRange())
		testenv.RegisterCell(ctx, k8sClient, cc, "identity-"+ns.Name)
		stop := testenv.StartCellHeartbeat(ctx, k8sClient, cc.Name, "identity-"+ns.Name, 2)
		m := newMachine()
		placeOn("web.e1", cc)
		asBroker("web.e1", onHost(2, 1))

		By("stopping the cell's renewals")
		stop()
		var loss string
		Eventually(func(g Gomega) {
			got := &computev1alpha1.ComputeCell{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), got)).To(Succeed())
			loss = computev1alpha1.LossID(got)
			g.Expect(loss).NotTo(BeEmpty())
		}).Should(Succeed())
		Eventually(awaitingExclusion(m, loss)).Should(Succeed())
		Consistently(held(m)).WithTimeout(advanceBackoff).Should(Succeed(), "no automatic recovery across a cell's loss")

		By("the operator asking for the Machine's recovery")
		annotate(m, "1")
		Consistently(held(m)).WithTimeout(2*time.Second).Should(Succeed(), "the recover annotation does not override the cell's hold")

		By("confirming the exclusion of another loss")
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, "an-earlier-loss")
		Consistently(held(m)).WithTimeout(2*time.Second).Should(Succeed(), "a stale confirmation confirms nothing")

		By("confirming the exclusion of the current loss")
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{hostAddress}), "the host of an excluded cell is fenced at its addresses")
			g.Expect(epochOf(g, m)).To(Equal(1 + w + 1))
		}).Should(Succeed())
	})

	It("is readmitted only once no Machine whose current epoch is on it has a Fence in progress", func() {
		m := newMachine()
		advancesLater(m)
		cc := testenv.CreateCell(ctx, k8sClient, "readmit-"+ns.Name, nil)
		placeOn("web.e1", cc)
		loss := "loss-" + ns.Name
		testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonBackingOff), "fenced, and held")
		}).Should(Succeed())

		By("readmitting the cell while epoch 1, fenced, is still the Machine's current one")
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationReadmit, loss)
		lost := func(g Gomega) *metav1.Condition {
			got := &computev1alpha1.ComputeCell{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), got)).To(Succeed())
			return meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionLost)
		}
		Eventually(func(g Gomega) { g.Expect(lost(g).Message).To(ContainSubstring("readmission waits")) }).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(lost(g)).NotTo(BeNil(), "its copy of epoch 1 could run again beside the recovery")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("moving the Machine past the fenced epoch")
		annotate(m, "1")
		active(1 + w + 1)
		Eventually(func(g Gomega) {
			g.Expect(lost(g)).To(BeNil())
			l := &coordinationv1.Lease{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)}, l)).To(Succeed())
			g.Expect(l.Annotations).To(HaveKeyWithValue(computev1alpha1.AnnotationCellReadmitted, loss))
			g.Expect(l.Annotations).NotTo(HaveKey(computev1alpha1.AnnotationCellLost))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})
})
