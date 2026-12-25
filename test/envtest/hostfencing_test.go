// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A NetworkAttachmentClass's hostFencing, on a network plugin that declares no way
// to cut off a lost host: central's plugin evpn stops declaring subject-fencing.
var _ = Describe("host fencing", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	subjectFencing := func(declared bool) {
		GinkgoHelper()
		value, want := "", ConsistOf(networkingv1alpha1.NetworkPluginCapabilityDelegation)
		if declared {
			value, want = "true", ConsistOf(networkingv1alpha1.NetworkPluginCapabilityDelegation, networkingv1alpha1.NetworkPluginCapabilitySubjectFencing)
		}
		network.Backend.SetCapability(capability.SubjectFencing, value)
		Eventually(func(g Gomega) {
			p := &networkingv1alpha1.NetworkPlugin{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: network.Plugin}, p)).To(Succeed())
			g.Expect(p.Status.Capabilities).To(want)
		}).Should(Succeed())
	}
	// reported waits until the reports of the plugin say the same as its capabilities. They
	// follow in its next round, and cannot any more once a grant depends on the guarantee.
	reported := func(guarantee runtimev1alpha1.ExclusionGuarantee) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			l := &runtimev1alpha1.HostProviderStatusList{}
			g.Expect(central.List(ctx, l)).To(Succeed())
			for _, r := range l.Items {
				if r.Spec.ProviderRef.Kind == runtimev1alpha1.ProviderNetworkPlugin && r.Spec.ProviderRef.Name == network.Plugin {
					g.Expect(r.Status.ExclusionGuarantee).To(Equal(guarantee), r.Name)
				}
			}
		}).Should(Succeed())
	}
	condition := func(g Gomega, m *computev1alpha1.Machine, name string) *metav1.Condition {
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		return meta.FindStatusCondition(got.Status.Conditions, name)
	}
	networkEntry := func(g Gomega, fence string) *runtimev1alpha1.FenceEnforcerStatus {
		f := &runtimev1alpha1.Fence{}
		g.Expect(central.Get(ctx, key(fence), f)).To(Succeed())
		e := runtimev1alpha1.EnforcerStatus(f, network.Plugin)
		g.Expect(e).NotTo(BeNil())
		return e
	}
	// stop stops h, which returns to service at the end of the spec at the
	// latest; back returns it earlier.
	stop := func(h *fakeHost) (back func()) {
		h.stop()
		stopped := true
		back = func() {
			if stopped {
				stopped = false
				h.returnToService()
			}
		}
		DeferCleanup(back)
		return back
	}
	// waits stops the host of m, a Machine whose class requires host fencing,
	// and waits until the recovery waits for that host, with nothing cut off;
	// then it checks for a while that it stays so.
	waits := func(m *computev1alpha1.Machine) (lostHost *fakeHost, back func()) {
		GinkgoHelper()
		lostHost = hostNamed(hosts, m.Status.Host)
		back = stop(lostHost)
		held := func(g Gomega) {
			err := central.Get(ctx, key(m.Name+".e1"), &runtimev1alpha1.Fence{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "Fence: %v", err)
			c := condition(g, m, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonHostFencingUnavailable))
			g.Expect(c.Message).To(ContainSubstring("of interface eth0 cannot cut off a lost host"))
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(machineOn(g, otherHost(lostHost), m)).To(BeFalse())
		}
		Eventually(held).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(held).WithTimeout(10 * time.Second).Should(Succeed())
		return lostHost, back
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "host-fencing-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func() {
			subjectFencing(true)
			reported(runtimev1alpha1.ExclusionProvided)
		})
	})

	It("recovers a Machine of a class that does not require it at the next epoch, and says that its interfaces were not cut off there", func() {
		subjectFencing(false)
		reported(runtimev1alpha1.ExclusionNotProvided)
		class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: "unfenced"},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: network.Plugin, HostFencing: networkingv1alpha1.HostFencingNotRequired}}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })

		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachineOn(ns.Name, "unfenced", "small", class.Name, vol, goldenOnly), 1)
		pinned := &runtimev1alpha1.NetworkAttachment{}
		Expect(golden.Get(ctx, key("unfenced.e1.eth0"), pinned)).To(Succeed())
		Expect(pinned.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingNotRequired), "the cell's copy carries the pin")
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		lostHost := hostNamed(hosts, m.Status.Host)
		back := stop(lostHost)

		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name))
		expectFenced(ns.Name, "unfenced.e1", runtimev1alpha1.FenceReasonHostLost, lostHost.storageAddresses, network.Plugin, runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(networkEntry(Default, "unfenced.e1").Message).To(And(
			ContainSubstring("its interfaces were not cut off from the network on the lost host"), ContainSubstring("does not declare subject-fencing")))
		Expect(storage.Backend.FencedHostAddresses(string(vol.UID))).To(Equal(lostHost.storageAddresses), "the storage is fenced as ever")
		next := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, key("unfenced.e2.eth0"), next)).To(Succeed())
		Expect(next.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingNotRequired))
		expectRoute(m, 2)

		back()
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).WithTimeout(30 * time.Second).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("holds the recovery of a Machine that requires it while its plugin no longer declares it, and goes on once it does", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "required", "small", vol, goldenOnly), 1)
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		subjectFencing(false)
		lostHost, back := waits(m)

		By("the plugin declaring subject-fencing again")
		subjectFencing(true)
		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name))
		expectFenced(ns.Name, "required.e1", runtimev1alpha1.FenceReasonHostLost, lostHost.storageAddresses, network.Plugin, runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(networkEntry(Default, "required.e1").Message).To(ContainSubstring("; its interfaces were cut off from the network"))

		back()
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).WithTimeout(30 * time.Second).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("lets an operator who made sure that the host is off recover it by hand: the recover annotation, and the confirmation on the Fence", func() {
		subjectFencing(false)
		reported(runtimev1alpha1.ExclusionNotProvided)
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "byhand", "small", vol, goldenOnly), 1)
		lostHost, back := waits(m)

		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			metav1.SetMetaDataAnnotation(&m.ObjectMeta, computev1alpha1.AnnotationRecover, "1")
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())

		By("the operator's word on the Fence, which requires the exclusion of a lost host too")
		Eventually(func(g Gomega) {
			f := &runtimev1alpha1.Fence{}
			g.Expect(central.Get(ctx, key("byhand.e1"), f)).To(Succeed())
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed, "powered off")
			g.Expect(central.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())

		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name))
		expectFenced(ns.Name, "byhand.e1", runtimev1alpha1.FenceReasonManual, lostHost.storageAddresses, network.Plugin, runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(storage.Backend.FencedHostAddresses(string(vol.UID))).To(Equal(lostHost.storageAddresses), "the way out fences the storage as HostLost does")
		Expect(networkEntry(Default, "byhand.e1").Message).To(ContainSubstring("its interfaces were not cut off from the network on the lost host"), "its plugin still cannot")

		back()
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).WithTimeout(30 * time.Second).Should(Succeed())
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("starts a Machine that requires it on a plugin that does not declare it, and has it run on once its lost host is back", func() {
		subjectFencing(false)
		reported(runtimev1alpha1.ExclusionNotProvided)
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "returns", "small", vol, goldenOnly), 1)
		lostHost, back := waits(m)

		back()
		Eventually(func(g Gomega) {
			c := condition(g, m, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(lostHost.name))
		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
	})
})
