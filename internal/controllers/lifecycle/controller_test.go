// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("lifecycle controller", func() {
	It("fences a Machine whose host is lost, waits for the Fence, then advances it, and reports it recovered", func() {
		network.HoldFence(key("web.e1"))
		m := newMachine("small")
		requestRecovery("web.e1")

		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.Epoch).To(Equal(int64(1)))
			g.Expect(f.Spec.Network).To(Equal(&runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: 1, Interfaces: []string{"eth0"},
				Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}}}))
			g.Expect(f.Spec.Enforcers).To(Equal([]string{"evpn"}))
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{hostAddress}), "a lost host is fenced at the addresses its instance reflects")
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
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
		network.ReleaseFence(key("web.e1"))
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAdvancing))
		}).Should(Succeed())
		Expect(network.FencedHostAddresses(m.UID, "eth0")).To(Equal([]string{hostAddress}), "the network provider got the lost host's address")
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

	It("never fences a lost host's address that a host which is not lost reports too, and says so in an event", func() {
		docker0, lostOnly := address(100), address(7)
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))

		By("a live host-2 and a lost host-3 sharing addresses with the lost host-1")
		newMachineNamed("db", "small")
		asBroker("db.e1", runtimeac.MachineInstanceStatus().WithHost(host(2)).WithHostAddresses(address(2), docker0))
		newMachineNamed("cache", "small")
		requestRecoveryOn("cache.e1", host(3), address(3), docker0, lostOnly)

		newMachine("small")
		requestRecoveryOn("web.e1", host(1), hostAddress, docker0, lostOnly)

		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{hostAddress, lostOnly}),
				"host-2, alive, reports docker0: it is not fenced; host-3 is lost too, so lostOnly is")
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(ctx, events, client.InNamespace(ns.Name))).To(Succeed())
			var notes []string
			for _, e := range events.Items {
				if e.Reason == lifecycle.ReasonSharedHostAddresses && e.InvolvedObject.Name == "web" {
					notes = append(notes, e.Message)
				}
			}
			g.Expect(notes).To(ConsistOf(ContainSubstring(docker0)))
			g.Expect(notes[0]).NotTo(ContainSubstring(lostOnly))
		}).Should(Succeed())
	})

	It("neither completes nor advances past a Fence an enforcer reported Failed", func() {
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())

		By("evpn reporting Failed under its own field manager")
		f := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		failed := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithEnforcers(
			runtimeac.FenceEnforcerStatus().WithName("evpn").WithPhase(runtimev1alpha1.FenceEnforcerFailed).WithMessage("backend down")))
		Expect(network.Provider.Status().Apply(ctx, failed, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager("evpn")), client.ForceOwnership)).To(Succeed())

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

	It("recovers only the instances placed before their cell was Lost, so a new epoch placed on the Lost cell does not loop", func() {
		m := newMachine("small")
		e1 := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), e1)).To(Succeed())
		cc := testenv.CreateCell(ctx, k8sClient, "dead-"+ns.Name, nil, hostRange())
		// place plays a scheduler that keeps placing on the Lost cell, as one
		// whose cache has not seen Lost yet does.
		place := func(name string) {
			inst := &runtimev1alpha1.MachineInstance{}
			if err := k8sClient.Get(ctx, key(name), inst); err != nil || inst.Spec.CellRef != nil {
				return
			}
			placement := runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).
				WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID)))
			Expect(k8sClient.Apply(ctx, placement, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		}
		place("web.e1")
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress))

		By("declaring the cell Lost a second after epoch 1 was created, and later than that, and confirming its exclusion")
		lostAt := metav1.NewTime(e1.CreationTimestamp.Add(time.Second))
		Eventually(time.Now).Should(BeTemporally(">", lostAt.Add(time.Second)))
		testenv.DeclareCellLost(ctx, k8sClient, cc, "loss-"+ns.Name, lostAt.Time)
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, "loss-"+ns.Name)

		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonCellLost))
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{hostAddress}), "a lost cell's host is fenced at its addresses")
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())

		By("placing every new epoch on the Lost cell")
		Consistently(func(g Gomega) {
			place(fmt.Sprintf("web.e%d", epochOf(g, m)))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)), "epoch 2 was placed after the cell was Lost: no victim of its loss")
			noFence(g, "web.e2")
		}).WithTimeout(advanceBackoff + 3*time.Second).Should(Succeed())
	})

	It("reports an instance scheduled onto a cell after it was Lost, and leaves it to the operator", func() {
		m := newMachine("small")
		e1 := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), e1)).To(Succeed())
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
		placement := runtimeac.MachineInstance("web.e1", ns.Name).WithUID(e1.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID)))
		Expect(k8sClient.Apply(ctx, placement, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())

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
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("backs off between the advances of a Machine whose new epochs keep getting lost", func() {
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())

		By("losing epoch 2 at once: the advance waits for the backoff")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		requestRecovery("web.e2")
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e2"))).To(BeTrue())
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonBackingOff))
			g.Expect(recoveryOf(g, m).Message).To(ContainSubstring("backs off"))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).
			WithTimeout(advanceBackoff - 2*time.Second).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(3))) }).Should(Succeed())

		// Creation timestamps have a resolution of a second, and the backoff is
		// measured from them: each wait is checked short of its length by
		// what that, and the Fence's enforcement, can take off it.
		By("losing epoch 3 at once too: the backoff doubles")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e3"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		requestRecovery("web.e3")
		Eventually(func(g Gomega) { g.Expect(lifecycle.Complete(fenceOf(g, "web.e3"))).To(BeTrue()) }).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(3))) }).
			WithTimeout(2*advanceBackoff - 4*time.Second).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(4))) }).Should(Succeed())
	})

	It("completes the Fence of an epoch whose instance is gone, then waits for the operator, as its policy is unknown", func() {
		network.HoldFence(key("web.e1"))
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonFencing)) }).Should(Succeed())

		By("deleting the fenced epoch's instance, which the instance controller does not re-create")
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		network.ReleaseFence(key("web.e1"))

		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue(), "the enforcers are done, instance or not")
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonInstanceGone))
			g.Expect(c.Message).To(ContainSubstring("instance is gone"))
			g.Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("drops the broker's hold on the fenced epoch's grants only once the Fence is Complete", func() {
		network.HoldFence(key("web.e1"))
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

		network.ReleaseFence(key("web.e1"))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound), "the Complete Fence stands in for the cell's release")
	})

	It("keeps the broker's hold on a grant of the fenced epoch that the Fence does not list", func() {
		network.HoldFence(key("web.e1"))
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
		epoch1 := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), epoch1)).To(Succeed())
		late.Spec.InstanceUID = epoch1.UID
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

		network.ReleaseFence(key("web.e1"))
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

	It("fences a Machine whose host answered another binding with reason BindingChanged, without its live host's addresses, and advances it", func() {
		m := newMachine("small")
		requestRecoveryFor("web.e1", host(1), runtimev1alpha1.ReasonBindingChanged, hostAddress)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonBindingChanged))
			g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "the host is alive")
			g.Expect(f.Spec.HostExclusionRequired).To(BeFalse())
			g.Expect(lifecycle.Complete(f)).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		Expect(network.FencedHostAddresses(m.UID, "eth0")).To(BeEmpty())
	})

	It("fences a Machine whose machine terminated with reason Terminated, without its live host's addresses, and advances it", func() {
		m := newMachine("small")
		requestRecoveryFor("web.e1", host(1), runtimev1alpha1.ReasonTerminated, hostAddress)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonTerminated))
			g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "the host is alive")
			g.Expect(f.Spec.HostExclusionRequired).To(BeFalse())
			g.Expect(lifecycle.Complete(f)).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		Expect(network.FencedHostAddresses(m.UID, "eth0")).To(BeEmpty())
	})

	It("fences a Machine whose machine terminated, then waits for the operator, when the policy is Wait", func() {
		m := newMachine("careful")
		requestRecoveryFor("web.e1", host(1), runtimev1alpha1.ReasonTerminated, hostAddress)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonTerminated))
			g.Expect(lifecycle.Complete(f)).To(BeTrue())
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("Terminated"))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("only reports a Machine whose machine terminated when the policy is Manual", func() {
		m := newMachineNamed("web", "manual")
		requestRecoveryFor("web.e1", host(1), runtimev1alpha1.ReasonTerminated, hostAddress)
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("Terminated"))
		}).Should(Succeed())
		Consistently(func(g Gomega) { noFence(g, "web.e1") }).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("reports a Machine every host of its cell rejected for want of room, and leaves it to the operator", func() {
		m := newMachine("small")
		rejected := condition("web.e1", runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonRejected).
			WithStatus(metav1.ConditionFalse).WithMessage("no live host of cell cell-a has room for class small; hosts h-a, h-b rejected it for want of room")
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithConditions(rejected))
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("h-a, h-b rejected it"))
			g.Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
		}).Should(Succeed())
		Consistently(func(g Gomega) { noFence(g, "web.e1") }).WithTimeout(time.Second).Should(Succeed())
	})

	It("releases what a Complete Fence covers before a deleted Machine goes", func() {
		m := newMachine("careful")
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
		holdAsBroker(grant)
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
		}).Should(Succeed())

		By("deleting the Machine while the Wait policy holds its fenced epoch, whose cell never releases the grant")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound), "the Complete Fence stands in for the dead cell's release")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web"), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
	})

	// fencedUnderWait makes the Machine web of the Wait class, has the broker
	// hold its grant web.e1.eth0 when held, and waits until epoch 1 is fenced
	// and held for the operator.
	fencedUnderWait := func(held bool) (*computev1alpha1.Machine, *runtimev1alpha1.NetworkAttachment) {
		m := newMachine("careful")
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
		if held {
			holdAsBroker(grant)
		}
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
		}).Should(Succeed())
		return m, grant
	}

	It("releases a fenced grant whose Fence was deleted before it, and lets the Machine go", func() {
		m, grant := fencedUnderWait(true)
		Expect(fenceOf(Default, "web.e1").Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "a Complete Fence is held")

		By("deleting the Fence, then the grant, then the Machine")
		Expect(k8sClient.Delete(ctx, fenceOf(Default, "web.e1"))).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Finalizers).To(ContainElement(lifecycle.FinalizerRelease))
		}).WithTimeout(time.Second).Should(Succeed(), "held while it covers a grant the broker holds")
		Expect(k8sClient.Delete(ctx, grant)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound), "the deleted Fence still stands in for the dead cell's release")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.Fence{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web"), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("releases what a Complete Fence covers when everything goes at once, the Fence first, as in a namespace's deletion", func() {
		m, grant := fencedUnderWait(true)
		for _, obj := range []client.Object{
			fenceOf(Default, "web.e1"),
			grant,
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}},
			m,
		} {
			Expect(k8sClient.Delete(ctx, obj)).To(Succeed())
		}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.Fence{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web"), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("never holds a deleted Fence when the broker holds nothing it covers", func() {
		fencedUnderWait(false)
		Expect(fenceOf(Default, "web.e1").Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "a Complete Fence is held")
		Expect(k8sClient.Delete(ctx, fenceOf(Default, "web.e1"))).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.Fence{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("holds the Fence of a Machine that stays until what it covers is gone after the advance, then keeps it unheld", func() {
		m, _ := fencedUnderWait(true)
		Expect(fenceOf(Default, "web.e1").Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "a Complete Fence is held")

		annotate(m, "1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Finalizers).To(BeEmpty())
			g.Expect(f.DeletionTimestamp).To(BeNil(), "the Fence stays for audit")
		}).Should(Succeed())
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

		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		Expect(inst.Status.HostAddresses).To(Equal([]string{hostAddress}), "the instance shows its host's addresses")

		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{hostAddress}), "a lost host is fenced at its addresses, whoever asks for the recovery")
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		Expect(network.FencedHostAddresses(m.UID, "eth0")).To(Equal([]string{hostAddress}), "the network provider got the lost host's address")
	})

	It("recovers on the operator's annotation, and only from the epoch it names", func() {
		m := newMachine("small")
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
		annotate(m, "7")
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "the host is alive")
			g.Expect(f.Spec.HostExclusionRequired).To(BeFalse())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		Expect(network.FencedHostAddresses(m.UID, "eth0")).To(BeEmpty())
		Consistently(func(g Gomega) {
			noFence(g, "web.e2")
			g.Expect(epochOf(g, m)).To(Equal(int64(2)), "the annotation names an epoch the Machine left")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	DescribeTable("holds the recovery of a lost host the network cannot cut off, and lets the operator recover it by hand",
		func(before func() []string, cause string) {
			addresses := before()
			m := newMachine("small") // of class evpn, which requires host fencing
			requestRecoveryOn("web.e1", host(1), addresses...)
			held := func(g Gomega) {
				e := runtimev1alpha1.EnforcerStatus(fenceOf(g, "web.e1"), "evpn")
				g.Expect(e).NotTo(BeNil())
				g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
				c := recoveryOf(g, m)
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
				g.Expect(c.Message).To(And(ContainSubstring("the lost host was not cut off"), ContainSubstring(cause)))
				g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			}
			Eventually(held).Should(Succeed())
			Consistently(held).WithTimeout(2 * time.Second).Should(Succeed())

			By("ordering the recovery, and confirming that the host is off")
			first := fenceOf(Default, "web.e1")
			annotate(m, "1")
			Consistently(held).WithTimeout(2*time.Second).Should(Succeed(), "the annotation alone overrides no Fence")
			Expect(k8sClient.Delete(ctx, first)).To(Succeed())
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.UID).NotTo(Equal(first.UID))
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
				g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "a shared address is withheld from a Manual Fence too")
				g.Expect(f.Spec.HostExclusionRequired).To(BeTrue(), "the order to recover vouches for no host")
				metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed, "powered off")
				g.Expect(k8sClient.Update(ctx, f)).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
			Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
			runs("web.e2")
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonRecovered)) }).Should(Succeed())
		},
		Entry("its host reported no address", func() []string { return nil }, "names no address"),
		Entry("a host that is not lost reports its only address too", func() []string {
			newMachineNamed("neighbour", "small")
			asBroker("neighbour.e1", runtimeac.MachineInstanceStatus().WithHost(host(2)).WithHostAddresses(hostAddress))
			return []string{hostAddress}
		}, "names no address"),
	)
})
