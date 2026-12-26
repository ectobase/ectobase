// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("lifecycle controller", func() {
	// notes are the messages of web's events of reason.
	notes := func(g Gomega, reason string) (notes []string) {
		events := &corev1.EventList{}
		g.Expect(k8sClient.List(ctx, events, client.InNamespace(ns.Name))).To(Succeed())
		for _, e := range events.Items {
			if e.Reason == reason && e.InvolvedObject.Name == "web" {
				notes = append(notes, e.Message)
			}
		}
		return notes
	}

	It("never fences a lost host's address that a host which is not lost reports too, and says so in an event", func() {
		docker0 := address(100)
		cc := atHome()
		newMachineNamed("db", "small")
		placeOn("db.e1", cc)
		asBroker("db.e1", onHost(2, 2).WithHostAddresses(docker0))

		m := newMachine()
		placeOn("web.e1", cc)
		lists(cc, 1, true)
		asBroker("web.e1", onHost(2, 1).WithHostAddresses(docker0))
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{address(1)}), "host-2, alive, reports docker0")
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			said := notes(g, lifecycle.ReasonSharedHostAddresses)
			g.Expect(said).To(ConsistOf(ContainSubstring(docker0)))
			g.Expect(said[0]).NotTo(ContainSubstring(address(1) + ","))
		}).Should(Succeed())
	})

	It("neither completes nor advances past a Fence an enforcer reported Failed", func() {
		hold(testenv.StepFence("dnet"))
		m := newMachine()
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			testenv.SetEnforcement(f, "dnet", runtimev1alpha1.FenceEnforcerFailed, "backend down")
			g.Expect(delegates.Provider().Status().Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
			g.Expect(c.Message).To(ContainSubstring("dnet: backend down"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeFalse(), "a Failed enforcer did not enforce the Fence")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("recovers only what was placed before its cell was Lost, so a new range placed on the Lost cell does not loop", func() {
		m := newMachine()
		e1 := assignment(Default, 1)
		cc := testenv.CreateCell(ctx, k8sClient, "dead-"+ns.Name, nil, hostRange())
		placeOn("web.e1", cc)

		By("declaring the cell Lost a second after epoch 1 was created, and later than that, and confirming its exclusion")
		lostAt := metav1.NewTime(e1.CreationTimestamp.Add(time.Second))
		Eventually(time.Now).Should(BeTemporally(">", lostAt.Add(time.Second)))
		testenv.DeclareCellLost(ctx, k8sClient, cc, "loss-"+ns.Name, lostAt.Time)
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, "loss-"+ns.Name)
		const next = 1 + w + 1
		a := active(next)
		Expect(fenceOf(Default, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonCellLost))

		By("a scheduler that has not seen the loss yet placing the new range there")
		placeOn(a.Name, cc)
		Consistently(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(next), "it was placed after the cell was Lost: no victim of its loss")
			noFence(g, a.Name)
		}).WithTimeout(advanceBackoff + 3*time.Second).Should(Succeed())
	})

	It("reports an instance scheduled onto a cell after it was Lost, and leaves it to the operator", func() {
		m := newMachine()
		e1 := assignment(Default, 1)
		cc := testenv.CreateCell(ctx, k8sClient, "late-"+ns.Name, nil)

		By("declaring the cell Lost a second after epoch 1 was created, and confirming its exclusion")
		lostAt := metav1.NewTime(e1.CreationTimestamp.Add(time.Second))
		Eventually(time.Now).Should(BeTemporally(">", lostAt.Add(time.Second)))
		testenv.DeclareCellLost(ctx, k8sClient, cc, "loss-"+ns.Name, lostAt.Time)
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, "loss-"+ns.Name)

		By("scheduling epoch 1 onto it now, as a scheduler whose cache has not seen Lost yet")
		scheduled := runtimeac.MachineInstance("web.e1", ns.Name).WithUID(e1.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionScheduled).WithStatus(metav1.ConditionTrue).
				WithReason("Scheduled").WithMessage("test").WithLastTransitionTime(metav1.Now())))
		Expect(k8sClient.Status().Apply(ctx, scheduled, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		placeOn("web.e1", cc)

		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring(cc.Name))
			g.Expect(c.Message).To(ContainSubstring("after it was Lost"))
			g.Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)), "created before the loss, but scheduled after it: no victim")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		active(1 + w + 1)
	})

	It("drops the broker's hold on a fenced grant only once the Fence is Complete", func() {
		hold(testenv.StepFence("dnet"))
		m := newMachine()
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
		holdAsBroker(grant)
		annotate(m, "1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())

		By("deleting the grant while the Fence is held: the broker's finalizer keeps it")
		Expect(k8sClient.Delete(ctx, grant)).To(Succeed())
		Consistently(func(g Gomega) {
			held := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), held)).To(Succeed())
			g.Expect(controllerutil.ContainsFinalizer(held, runtimev1alpha1.FinalizerBroker)).To(BeTrue())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		release()
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{}) // the Complete Fence stands in for the cell's release
	})

	It("cuts off with the whole Machine what was taken from its spec and is still held", func() {
		m := newMachineNamed("web", "small", func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "dnet"}})
		})
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth1"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		holdGrant("web.e1.eth1")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Spec.Interfaces = got.Spec.Interfaces[:1]
			g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth1"), na)).To(Succeed())
			g.Expect(na.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Network).To(HaveValue(HaveField("Interfaces", ConsistOf("eth0", "eth1"))))
		}).Should(Succeed())
		gone("web.e1.eth1", &runtimev1alpha1.NetworkAttachment{})
		active(1 + w + 1)
	})

	// fencedAndWaiting is web once its first range is fenced, as its cell is Lost. It stays at
	// that until annotate(m, "1"). With held, the broker holds its interface.
	fencedAndWaiting := func(held bool) (*computev1alpha1.Machine, *runtimev1alpha1.NetworkAttachment) {
		GinkgoHelper()
		m := newMachine()
		advancesLater(m)
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
		if held {
			holdAsBroker(grant)
		}
		loseCellOf("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonBackingOff))
		}).Should(Succeed())
		return m, grant
	}

	It("releases what a Complete Fence covers before a deleted Machine goes", func() {
		m, _ := fencedAndWaiting(true)
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{}) // the dead cell never releases it
		gone("web", &computev1alpha1.Machine{})
	})

	// The broker's hold goes with the Fence. The delegation's own goes with the assignment:
	// once the Machine has another epoch, or is deleted.
	DescribeTable("releases a fenced grant whose Fence was deleted before it", func(then func(m *computev1alpha1.Machine)) {
		m, grant := fencedAndWaiting(true)
		Expect(fenceOf(Default, "web.e1").Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "a Complete Fence is held")

		By("deleting the Fence, then the grant")
		Expect(k8sClient.Delete(ctx, fenceOf(Default, "web.e1"))).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Finalizers).To(ContainElement(lifecycle.FinalizerRelease))
		}).WithTimeout(time.Second).Should(Succeed(), "held while it covers a grant the broker holds")
		Expect(k8sClient.Delete(ctx, grant)).To(Succeed())
		Eventually(func(g Gomega) { // the deleted Fence still stands in for the dead cell's release
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(grant), grant)).To(Succeed())
			g.Expect(grant.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerDelegation))
		}).Should(Succeed())
		gone("web.e1", &runtimev1alpha1.Fence{})

		then(m)
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
		gone("web.e1", &runtimev1alpha1.MachineInstance{})
	},
		Entry("and its Machine then", func(m *computev1alpha1.Machine) {
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			gone("web", &computev1alpha1.Machine{})
		}),
		Entry("and its Machine goes on", func(m *computev1alpha1.Machine) {
			annotate(m, "1")
			active(1 + w + 1)
		}),
	)

	It("releases what a Complete Fence covers when everything goes at once, the Fence first, as in a namespace's deletion", func() {
		m, grant := fencedAndWaiting(true)
		for _, obj := range []client.Object{fenceOf(Default, "web.e1"), grant, assignment(Default, 1), m} {
			Expect(k8sClient.Delete(ctx, obj)).To(Succeed())
		}
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
		gone("web.e1", &runtimev1alpha1.Fence{})
		gone("web", &computev1alpha1.Machine{})
	})

	It("never holds a deleted Fence when the broker holds nothing it covers", func() {
		fencedAndWaiting(false)
		Expect(fenceOf(Default, "web.e1").Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "a Complete Fence is held")
		Expect(k8sClient.Delete(ctx, fenceOf(Default, "web.e1"))).To(Succeed())
		gone("web.e1", &runtimev1alpha1.Fence{})
	})

	It("holds the Fence of a Machine that stays until what it covers is gone after the advance, then keeps it unheld", func() {
		m, _ := fencedAndWaiting(true)
		Expect(fenceOf(Default, "web.e1").Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "a Complete Fence is held")

		annotate(m, "1")
		active(1 + w + 1)
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Finalizers).To(BeEmpty())
			g.Expect(f.DeletionTimestamp).To(BeNil(), "the Fence stays for audit")
		}).Should(Succeed())
	})

	It("recovers on the operator's annotation, and only from the epoch it names", func() {
		m := newMachine()
		annotate(m, "7000")
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		const next = 1 + w + 1
		a := active(next)
		Expect(fenceOf(Default, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
		Consistently(func(g Gomega) {
			noFence(g, a.Name)
			g.Expect(epochOf(g, m)).To(Equal(next), "the annotation names an epoch the Machine left")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})
})
