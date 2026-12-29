// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("network classes", func() {
	ctx := context.Background()
	f := newFixture()
	// newClass makes a class of the spec's plugin.
	newClass := func(name string, spec networkingv1alpha1.NetworkAttachmentClassSpec) *networkingv1alpha1.NetworkAttachmentClass {
		GinkgoHelper()
		spec.Plugin = f.plugin
		class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: name + "-" + f.ns.Name}, Spec: spec}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(k8sClient.Delete(ctx, class)) })
		return class
	}
	granted := func(name string) *runtimev1alpha1.NetworkAttachment {
		GinkgoHelper()
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, f.key(name), na).Should(Succeed())
		return na
	}

	It("pins the class at an interface's first grant, copies the previous grant at later epochs, and labels the grant with its plugin", func() {
		plugin := &networkingv1alpha1.NetworkPlugin{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: f.plugin}, plugin)).To(Succeed())
		class := newClass("pinned", networkingv1alpha1.NetworkAttachmentClassSpec{
			Selectors:   []networkingv1alpha1.NetworkPluginSelector{{CEL: &networkingv1alpha1.CELSelector{Expression: `plugin.name != ""`}}},
			DeviceKinds: []networkingv1alpha1.DeviceKind{"TAP"},
		})
		m := f.started(func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = []computev1alpha1.MachineInterface{nic("eth0", class.Name)}
		})
		first := granted("web.e1.eth0")
		Expect(first.Spec.PluginRef).To(Equal(&runtimev1alpha1.NetworkPluginReference{Name: f.plugin, UID: plugin.UID}))
		Expect(first.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, f.plugin))
		Expect(first.Spec.LiveMigration).To(BeFalse())
		Expect(first.Spec.DeviceKinds).To(ConsistOf(runtimev1alpha1.DeviceKindTAP))
		Expect(first.Spec.Selectors).To(HaveLen(1))
		asFirst := func(na *runtimev1alpha1.NetworkAttachment) {
			GinkgoHelper()
			Expect(na.Spec.PluginRef).To(Equal(first.Spec.PluginRef))
			Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, f.plugin))
			Expect(na.Spec.LiveMigration).To(BeFalse())
			Expect(na.Spec.Selectors).To(Equal(first.Spec.Selectors))
			Expect(na.Spec.DeviceKinds).To(Equal(first.Spec.DeviceKinds))
		}

		By("editing the class, then adding an interface: the new one pins the edited class, the grant created before keeps what it pinned")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(class), class)).To(Succeed())
		class.Spec.LiveMigration, class.Spec.Selectors, class.Spec.DeviceKinds = true, nil, nil
		Expect(k8sClient.Update(ctx, class)).To(Succeed())
		f.update(m, func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth1", class.Name))
		})
		asEdited := func(na *runtimev1alpha1.NetworkAttachment) {
			GinkgoHelper()
			Expect(na.Spec.LiveMigration).To(BeTrue())
			Expect(na.Spec.Selectors).To(BeEmpty())
			Expect(na.Spec.DeviceKinds).To(BeEmpty())
		}
		asEdited(granted("web.e1.eth1"))
		Eventually(func(g Gomega) { g.Expect(f.instanceAt(g, 1).Spec.Interfaces).To(HaveLen(2)) }).Should(Succeed())
		asFirst(granted("web.e1.eth0"))

		By("deleting the class, then advancing the epoch as a recovery does: the grants copy the previous ones")
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		f.advance(m, 3+2*w) // the range before is that of eth1
		f.activeAt(3 + 2*w)
		asFirst(granted("web.e2003.eth0"))
		asEdited(granted("web.e2003.eth1"))
		Expect(granted("web.e2003.eth1").Spec.Epoch).To(Equal(3+2*w), "what an assignment begins with has its range")

		By("registering the plugin anew under its name: it takes over no interface")
		testenv.LoseRegistration(ctx, "networkplugins", plugin.Name)
		testenv.RegisterNetworkPlugin(ctx, k8sClient, testenv.CentralConfig(), f.plugin, "another-"+f.plugin)
		f.advance(m, 4+3*w)
		f.shows(m, computev1alpha1.ReasonNoProvider, "interface eth0: network plugin "+f.plugin+" is not registered")
		Expect(k8sClient.Get(ctx, f.key("web.e3004.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
	})

	It("shows an interface whose class is gone before its first grant, takes no volume epoch before the first epoch, and grants it once the class exists", func() {
		spec := networkingv1alpha1.NetworkAttachmentClassSpec{}
		class := newClass("late", spec)
		// No Volume yet, so the Machine starts only after the class went: admission saw it.
		m := f.machine(func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = []computev1alpha1.MachineInterface{nic("eth0", class.Name)}
		})
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		f.newVolume("web-root", f.pool)
		f.shows(m, computev1alpha1.ReasonNoProvider, "interface eth0: NetworkAttachmentClass \""+class.Name+"\" not found")
		Expect(f.status(Default, m).Epoch).To(BeZero())
		Expect(f.counter("web-root")).To(BeZero())
		newClass("late", spec)
		f.activeAt(1)
		Expect(granted("web.e1.eth0").Spec.PluginName()).To(Equal(f.plugin))
	})

	It("shows an interface added without a class, or whose plugin is not registered, on NetworkReady, and the rest goes on", func() {
		m := f.started()
		networkSays := func(reason, message string) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				c := f.condition(g, m, computev1alpha1.ConditionNetworkReady)
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(reason))
				g.Expect(c.Message).To(And(ContainSubstring("interface eth1"), ContainSubstring(message)))
			}).Should(Succeed())
			f.shows(m, computev1alpha1.ReasonDelegated, "")
			Expect(f.instanceAt(Default, 1).Spec.Interfaces).To(HaveLen(1))
		}
		absent := "absent-" + f.plugin
		class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: absent},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: absent}}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth1", absent)) })
		networkSays(computev1alpha1.ReasonNoProvider, absent)
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		networkSays(computev1alpha1.ReasonClassNotFound, absent)

		By("the plugin registered, with a class of its name")
		f.d.Plugin(ctx, absent)
		Expect(granted("web.e1.eth1").Spec.PluginName()).To(Equal(absent))
		Eventually(func(g Gomega) {
			g.Expect(meta.FindStatusCondition(f.status(g, m).Conditions, computev1alpha1.ConditionNetworkReady)).To(BeNil())
		}).Should(Succeed())
	})
	It("keeps the class and the ref that a grant was made with, and says on the Machine that another one waits for the next assignment", func() {
		to := func(name string) *computev1alpha1.TypedObjectReference {
			return &computev1alpha1.TypedObjectReference{APIGroup: "test", Kind: "Network", Name: name}
		}
		refOf := func(grant string) string {
			GinkgoHelper()
			return granted(grant).Spec.BackendRef.Name
		}
		m := f.started(func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.Ref = to("a") })
		noChange := func(g Gomega) {
			g.Expect(meta.FindStatusCondition(f.status(g, m).Conditions, computev1alpha1.ConditionNetworkChangePending)).To(BeNil())
		}
		noChange(Default)
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.Ref = to("b") })
		Eventually(func(g Gomega) {
			c := f.condition(g, m, computev1alpha1.ConditionNetworkChangePending)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonOfflineMoveNeeded))
			g.Expect(c.Message).To(And(ContainSubstring("interface eth0"), ContainSubstring("Network a"), ContainSubstring("Network b"), ContainSubstring("offline move")))
		}).Should(Succeed())
		Expect(refOf("web.e1.eth0")).To(Equal("a"))
		na := granted("web.e1.eth0")
		na.Spec.BackendRef.Name = "b"
		Expect(k8sClient.Update(ctx, na)).To(Satisfy(apierrors.IsInvalid), "nobody changes it")

		By("the user taking the change back")
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.Ref = to("a") })
		Eventually(noChange).Should(Succeed())

		By("the next assignment")
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.Ref = to("b") })
		f.advance(m, 2+w)
		f.activeAt(2 + w)
		Expect(refOf("web.e1002.eth0")).To(Equal("b"))
		Eventually(noChange).Should(Succeed())
	})
})
