// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// E4: a Lost cell's Machines wait for the operator. Nothing fences or
// advances a Machine placed on a cell its CellReconciler declared Lost,
// whatever its recovery policy, and the operator's recover annotation
// included, until the operator confirms the exclusion of that loss on the
// ComputeCell; a confirmation of another loss confirms nothing. Readmission
// waits until no Machine whose current epoch is on the cell has a Fence in
// progress.
var _ = Describe("a Lost cell", func() {
	// place commits the Machine's instance name to cc, as the scheduler does.
	place := func(name string, cc *computev1alpha1.ComputeCell) {
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		placement := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID)))
		Expect(k8sClient.Apply(ctx, placement, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
	}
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
		m := newMachine("small")
		place("web.e1", cc)
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))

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
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("holds every policy, and a host's loss in it, until confirmed, then fences CellLost", func() {
		for _, class := range []string{"small", "careful", "manual"} {
			By("a Machine of class " + class)
			m := newMachineNamed("m-"+class, class)
			cc := testenv.CreateCell(ctx, k8sClient, class+"-"+ns.Name, nil)
			place("m-"+class+".e1", cc)
			loss := "loss-" + class + "-" + ns.Name
			testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
			if class == "manual" {
				Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator)) }).Should(Succeed())
			} else {
				Eventually(awaitingExclusion(m, loss)).Should(Succeed())
			}
			Consistently(func(g Gomega) {
				noFence(g, "m-"+class+".e1")
				g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			}).WithTimeout(2 * time.Second).Should(Succeed())

			testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
			if class == "manual" {
				Consistently(func(g Gomega) { noFence(g, "m-"+class+".e1") }).WithTimeout(time.Second).Should(Succeed(), "Manual still waits for its annotation")
				continue
			}
			Eventually(func(g Gomega) {
				g.Expect(fenceOf(g, "m-"+class+".e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonCellLost))
			}).Should(Succeed())
		}

		By("a host lost in a Lost cell")
		m := newMachineNamed("hostlost", "small")
		cc := testenv.CreateCell(ctx, k8sClient, "hostlost-"+ns.Name, nil, hostRange())
		place("hostlost.e1", cc)
		testenv.DeclareCellLost(ctx, k8sClient, cc, "loss-hl-"+ns.Name, time.Now().Add(time.Second))
		asBroker("hostlost.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonHostLost).
			WithMessage("host "+host(1)+" is lost").WithLastTransitionTime(metav1.Now())))
		Eventually(awaitingExclusion(m, "loss-hl-"+ns.Name)).Should(Succeed())
		Consistently(func(g Gomega) { noFence(g, "hostlost.e1") }).WithTimeout(2*time.Second).Should(Succeed(), "host recovery is automatic only in a cell that is not Lost")
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, "loss-hl-"+ns.Name)
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "hostlost.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(fenceOf(g, "hostlost.e1").Spec.HostExclusionRequired).To(BeFalse(), "the operator confirmed the exclusion of the whole cell")
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("is readmitted only once no Machine whose current epoch is on it has a Fence in progress", func() {
		m := newMachine("careful")
		cc := testenv.CreateCell(ctx, k8sClient, "readmit-"+ns.Name, nil)
		place("web.e1", cc)
		loss := "loss-" + ns.Name
		testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator), "Wait: fenced, and held")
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
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(lost(g)).To(BeNil())
			l := &coordinationv1.Lease{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cc.Name)}, l)).To(Succeed())
			g.Expect(l.Annotations).To(HaveKeyWithValue(computev1alpha1.AnnotationCellReadmitted, loss))
			g.Expect(l.Annotations).NotTo(HaveKey(computev1alpha1.AnnotationCellLost))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})
})
