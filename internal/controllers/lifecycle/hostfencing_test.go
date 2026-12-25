// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a lost host that the network cannot cut off", func() {
	ordered := func(g Gomega, name string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		return inst.Labels[runtimev1alpha1.LabelEndHostGeneration]
	}
	waitsFor := func(m *computev1alpha1.Machine) func(Gomega) {
		return func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonHostFencingUnavailable))
			g.Expect(c.Message).To(And(ContainSubstring("waits for its lost host to come back"), ContainSubstring("network plugin evpn of interface eth0 cannot cut off a lost host"),
				ContainSubstring("compute.ectobase.dev/recover=1"), ContainSubstring("the Fence web.e1 with runtime.ectobase.dev/host-exclusion-confirmed")))
			noFence(g, "web.e1")
			g.Expect(ordered(g, "web.e1")).To(BeEmpty(), "its host may still run others")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
	}
	confirmOff := func(fence string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			f := fenceOf(g, fence)
			metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed, "powered off")
			g.Expect(k8sClient.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
	}
	running := func() {
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
	}

	DescribeTable("has its Machine wait, until the operator recovers it by hand and says that the host is off", func(lose func()) {
		m := newMachine("small") // of class evpn, which requires host fencing
		networkCutsOffNoHost()
		lose()
		waits := waitsFor(m)
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		By("asking for another place, which says nothing of the host")
		reschedule(m, "a")
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		By("ordering the recovery, which vouches for no host either")
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(runtimev1alpha1.EnforcerStatus(f, "evpn")).To(HaveValue(And(
				HaveField("Phase", runtimev1alpha1.FenceEnforcerFailed), HaveField("Message", ContainSubstring(noWayToCutOff)))))
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(2 * time.Second).Should(Succeed())

		By("confirming that the host is off")
		confirmOff("web.e1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		runs("web.e2")
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonRecovered)) }).Should(Succeed())
	},
		Entry("once its cell asks for the recovery", func() { requestRecovery("web.e1") }),
		Entry("while its cell holds back every recovery, too", func() { heldBack("web.e1") }),
	)

	It("has an operator's order wait for the word that the host is off before anybody reports the loss", func() {
		m := newMachine("small")
		networkCutsOffNoHost()
		running()
		annotate(m, "1")
		waits := func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(f.Spec.LostHosts).To(BeEmpty())
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
			g.Expect(c.Message).To(And(ContainSubstring("the VM may still run on host "+host(1)), ContainSubstring("power that host off or reboot it"),
				ContainSubstring(runtimev1alpha1.AnnotationHostExclusionConfirmed), ContainSubstring(computev1alpha1.AnnotationReschedule)))
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		By("the host's cell saying that it is lost, which vouches for nothing")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.LostHosts).To(HaveLen(1)) }).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(2 * time.Second).Should(Succeed())

		confirmOff("web.e1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("is not asked about by an operator's order if the network cuts off the VM on whatever host", func() {
		m := newMachine("small")
		running()
		annotate(m, "1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Expect(fenceOf(Default, "web.e1").Spec.HostExclusionRequired).To(BeFalse())
	})

	It("lets the Machine run on in its epoch once the host is back", func() {
		m := newMachine("small")
		networkCutsOffNoHost()
		requestRecovery("web.e1")
		Eventually(waitsFor(m)).Should(Succeed())
		running()
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonRecovered)) }).Should(Succeed())
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("lets the epoch end as that of any terminated VM once the host is back and says that it is gone", func() {
		m := newMachine("small")
		networkCutsOffNoHost()
		requestRecovery("web.e1")
		Eventually(waitsFor(m)).Should(Succeed())
		requestRecoveryFor("web.e1", host(1), runtimev1alpha1.ReasonTerminated, hostAddress)
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		noFence(Default, "web.e1")
	})
})
