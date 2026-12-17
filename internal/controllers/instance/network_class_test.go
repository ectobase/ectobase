// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("network classes", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "netclass-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	It("pins the class at an interface's first grant, copies the previous grant at later epochs, and labels the grant with its plugin", func() {
		class := &networkingv1alpha1.NetworkAttachmentClass{
			ObjectMeta: metav1.ObjectMeta{Name: "pinned-" + ns.Name},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{
				Plugin:      "pin.test",
				Selectors:   []networkingv1alpha1.NetworkPluginSelector{{CEL: &networkingv1alpha1.CELSelector{Expression: `plugin.name == "pin.test"`}}},
				DeviceKinds: []networkingv1alpha1.DeviceKind{"TAP"},
			},
		}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, class)
		Expect(k8sClient.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "pin-small-" + ns.Name}, Spec: computev1alpha1.MachineClassSpec{
			Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		}})).To(Succeed())

		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "pin-small-" + ns.Name},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: class.Name}}},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		first := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), first).Should(Succeed())
		Expect(first.Spec.Plugin).To(Equal("pin.test"))
		Expect(first.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, "pin.test"))
		Expect(first.Spec.LiveMigration).To(BeFalse())
		Expect(first.Spec.DeviceKinds).To(ConsistOf(runtimev1alpha1.DeviceKindTAP))
		Expect(first.Spec.Selectors).To(HaveLen(1))

		By("editing the class: grants created before keep what they pinned")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(class), class)).To(Succeed())
		class.Spec.LiveMigration, class.Spec.Selectors, class.Spec.DeviceKinds = true, nil, nil
		Expect(k8sClient.Update(ctx, class)).To(Succeed())
		Consistently(func(g Gomega) {
			got := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), got)).To(Succeed())
			g.Expect(got.Spec.LiveMigration).To(BeFalse())
			g.Expect(got.Spec.Selectors).To(HaveLen(1))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("advancing the epoch: the next grant copies the previous one, not the edited class")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(2))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
		second := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), second).Should(Succeed())
		Expect(second.Spec.Plugin).To(Equal("pin.test"))
		Expect(second.Spec.LiveMigration).To(BeFalse())
		Expect(second.Spec.Selectors).To(Equal(first.Spec.Selectors))
		Expect(second.Spec.DeviceKinds).To(Equal(first.Spec.DeviceKinds))

		By("a new interface pins the edited class")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: class.Name}})
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		third := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth1"), third).Should(Succeed())
		Expect(third.Spec.LiveMigration).To(BeTrue())
		Expect(third.Spec.Selectors).To(BeEmpty())
	})
})
