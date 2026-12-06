// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("lifecycle controller", func() {
	It("fences a Machine whose host is lost, waits for the Fence, then advances it, and reports it recovered", func() {
		provider.HoldFence(key("web.e1"))
		m := newMachine("small")
		requestRecovery("web.e1")

		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.Epoch).To(Equal(int64(1)))
			g.Expect(f.Spec.Network).To(Equal(&runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: 1, Interfaces: []string{"eth0"}}))
			g.Expect(f.Spec.Enforcers).To(Equal([]string{"evpn"}))
			g.Expect(f.OwnerReferences).To(HaveLen(1))
			g.Expect(f.OwnerReferences[0].UID).To(Equal(m.UID))
			c := recoveryOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFencing))
			g.Expect(c.Message).To(ContainSubstring("waiting for: evpn"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(1)), "nothing advances without Complete")
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeFalse())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("letting the network provider enforce the Fence")
		provider.ReleaseFence(key("web.e1"))
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAdvancing))
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).
			Should(Satisfy(apierrors.IsNotFound), "the fenced epoch is pruned")
		Consistently(func(g Gomega) { noFence(g, "web.e2") }).WithTimeout(time.Second).Should(Succeed())

		By("reporting epoch 2 running")
		runs("web.e2")
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRecovered))
		}).Should(Succeed())
	})

	It("neither completes nor advances past a Fence an enforcer reported Failed", func() {
		provider.HoldFence(key("web.e1"))
		DeferCleanup(provider.ReleaseFence, key("web.e1"))
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())

		By("evpn reporting Failed under its own field manager")
		f := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		failed := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithEnforcers(
			runtimeac.FenceEnforcerStatus().WithName("evpn").WithPhase(runtimev1alpha1.FenceEnforcerFailed).WithMessage("backend down")))
		Expect(k8sClient.Status().Apply(ctx, failed, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager("evpn")), client.ForceOwnership)).To(Succeed())

		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
			g.Expect(c.Message).To(ContainSubstring("evpn: backend down"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeFalse(), "a Failed enforcer did not enforce the Fence")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("drops the broker's hold on the fenced epoch's grants only once the Fence is Complete", func() {
		provider.HoldFence(key("web.e1"))
		newMachine("small")
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
		holdAsBroker(grant)
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())

		By("deleting the grant while the Fence is held: the broker's finalizer keeps it")
		Expect(k8sClient.Delete(ctx, grant)).To(Succeed())
		Consistently(func(g Gomega) {
			held := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), held)).To(Succeed())
			g.Expect(controllerutil.ContainsFinalizer(held, runtimev1alpha1.FinalizerBroker)).To(BeTrue())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		provider.ReleaseFence(key("web.e1"))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound), "the Complete Fence stands in for the pool's release")
	})

	It("keeps the broker's hold on a grant of the fenced epoch that the Fence does not list", func() {
		provider.HoldFence(key("web.e1"))
		m := newMachine("small")
		listed := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), listed)).To(Succeed())
		holdAsBroker(listed)
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())

		By("a grant of epoch 1 appearing after the Fence was derived")
		late := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth9", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(m.UID),
				runtimev1alpha1.LabelMachine:    "web",
				runtimev1alpha1.LabelEpoch:      "1",
				runtimev1alpha1.LabelProvider:   "evpn",
			}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: "web.e1", Interface: "eth9", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(k8sClient.Create(ctx, late)).To(Succeed())
		holdAsBroker(late)
		DeferCleanup(func() {
			got := &runtimev1alpha1.NetworkAttachment{}
			if err := k8sClient.Get(ctx, key("web.e1.eth9"), got); err == nil {
				release := runtimeac.NetworkAttachment(got.Name, got.Namespace).WithUID(got.UID)
				Expect(k8sClient.Apply(ctx, release, client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
			}
		})
		Expect(k8sClient.Delete(ctx, listed)).To(Succeed())
		Expect(k8sClient.Delete(ctx, late)).To(Succeed())

		provider.ReleaseFence(key("web.e1"))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound), "the listed grant is released")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Consistently(func(g Gomega) {
			held := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth9"), held)).To(Succeed())
			g.Expect(controllerutil.ContainsFinalizer(held, runtimev1alpha1.FinalizerBroker)).To(BeTrue(),
				"the Fence never cut eth9 off, so it stands in for nobody's release of it")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("fences, then waits for the operator, when the policy is Wait", func() {
		m := newMachine("careful")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("Wait"))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("only reports a lost host when the policy is Manual, until the operator asks", func() {
		m := newMachine("manual")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("Manual"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("recovers on the operator's annotation, and only from the epoch it names", func() {
		m := newMachine("small")
		annotate(m, "7")
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			noFence(g, "web.e2")
			g.Expect(epochOf(g, m)).To(Equal(int64(2)), "the annotation names an epoch the Machine left")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})
})
