// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("network classes", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	// register creates NetworkPlugin name, which nobody serves, for the spec.
	register := func(name string) *networkingv1alpha1.NetworkPlugin {
		p := &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: networkingv1alpha1.NetworkPluginSpec{IdentityRef: networkingv1alpha1.ProviderIdentityReference{Name: "nobody", UID: "nobody"}}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(k8sClient.Delete(ctx, p)) })
		return p
	}
	deleteClass := func(class *networkingv1alpha1.NetworkAttachmentClass) error {
		return client.IgnoreNotFound(k8sClient.Delete(ctx, class))
	}
	setEpoch := func(m *computev1alpha1.Machine, epoch int64) {
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(epoch))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "netclass-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	It("pins the class at an interface's first grant, copies the previous grant at later epochs, and labels the grant with its plugin", func() {
		pluginProvider := testenv.ProviderClient(testenv.RegisterNetworkPlugin(ctx, k8sClient, testenv.CentralConfig(), "pin.test", testenv.TestProvider), testenv.Scheme())
		plugin := &networkingv1alpha1.NetworkPlugin{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "pin.test"}, plugin)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(k8sClient.Delete(ctx, plugin)) })
		class := &networkingv1alpha1.NetworkAttachmentClass{
			ObjectMeta: metav1.ObjectMeta{Name: "pinned-" + ns.Name},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{
				Plugin:      "pin.test",
				Selectors:   []networkingv1alpha1.NetworkPluginSelector{{CEL: &networkingv1alpha1.CELSelector{Expression: `plugin.name == "pin.test"`}}},
				DeviceKinds: []networkingv1alpha1.DeviceKind{"TAP"},
				HostFencing: networkingv1alpha1.HostFencingNotRequired,
			},
		}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(deleteClass, class)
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
		Expect(first.Spec.PluginRef).To(Equal(&runtimev1alpha1.NetworkPluginReference{Name: "pin.test", UID: plugin.UID}))
		Expect(first.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, "pin.test"))
		Expect(first.Spec.LiveMigration).To(BeFalse())
		Expect(first.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingNotRequired))
		Expect(first.Spec.DeviceKinds).To(ConsistOf(runtimev1alpha1.DeviceKindTAP))
		Expect(first.Spec.Selectors).To(HaveLen(1))

		By("editing the class, then adding an interface: the new one pins the edited class, the grant created before keeps what it pinned")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(class), class)).To(Succeed())
		class.Spec.LiveMigration, class.Spec.Selectors, class.Spec.DeviceKinds = true, nil, nil
		class.Spec.HostFencing = networkingv1alpha1.HostFencingRequired
		testenv.SetHostFencing(ctx, pluginProvider, "pin.test", true)
		Expect(k8sClient.Update(ctx, class)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: class.Name}})
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		third := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth1"), third)).To(Succeed())
			g.Expect(third.Spec.LiveMigration).To(BeTrue(), "eth1's grant pins the edited class")
		}).Should(Succeed())
		Expect(third.Spec.Selectors).To(BeEmpty())
		Expect(third.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingRequired))
		// The pass that created eth1's grant, after the edit, applied eth0's too.
		kept := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), kept)).To(Succeed())
		Expect(kept.Spec.LiveMigration).To(BeFalse())
		Expect(kept.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingNotRequired))
		Expect(kept.Spec.Selectors).To(Equal(first.Spec.Selectors))
		Expect(kept.Spec.DeviceKinds).To(Equal(first.Spec.DeviceKinds))

		By("advancing the epoch: the next grant copies the previous one, not the edited class")
		setEpoch(m, 2)
		second := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), second).Should(Succeed())
		Expect(second.Spec.PluginName()).To(Equal("pin.test"))
		Expect(second.Spec.LiveMigration).To(BeFalse())
		Expect(second.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingNotRequired))
		Expect(second.Spec.Selectors).To(Equal(first.Spec.Selectors))
		Expect(second.Spec.DeviceKinds).To(Equal(first.Spec.DeviceKinds))

		By("deleting the class and registering its plugin again, then advancing the epoch as a recovery does: the grants copy the previous ones, the first registration's UID too, and the host fencing it no longer declares")
		Expect(k8sClient.Delete(ctx, plugin)).To(Succeed())
		Expect(register("pin.test").UID).NotTo(Equal(plugin.UID))
		secondEth1 := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth1"), secondEth1).Should(Succeed())
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		setEpoch(m, 3)
		next := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e3.eth0"), next).Should(Succeed())
		Expect(next.Spec.PluginRef).To(Equal(first.Spec.PluginRef))
		Expect(next.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, "pin.test"))
		Expect(next.Spec.LiveMigration).To(BeFalse())
		Expect(next.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingNotRequired))
		Expect(next.Spec.Selectors).To(Equal(first.Spec.Selectors))
		Expect(next.Spec.DeviceKinds).To(Equal(first.Spec.DeviceKinds))
		nextEth1 := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e3.eth1"), nextEth1).Should(Succeed())
		Expect(nextEth1.Spec.LiveMigration).To(BeTrue())
		Expect(nextEth1.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingRequired))
		Expect(nextEth1.Spec.Selectors).To(BeEmpty())
	})

	It("shows an interface whose class is gone before its first grant on the Machine, takes no volume epoch, and grants it once the class exists", func() {
		netClass := "late-net-" + ns.Name
		machineClass := "late-small-" + ns.Name
		class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: netClass}, Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: "late.test", HostFencing: networkingv1alpha1.HostFencingNotRequired}}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(deleteClass, class)
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "late-data"}, Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi"),
		}}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())

		// The Machine waits for its MachineClass, so the class is gone before
		// the interface's first grant: admission saw it, the controller does not.
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "late"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: machineClass},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: netClass}}},
			Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(class), &networkingv1alpha1.NetworkAttachmentClass{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: machineClass}, Spec: computev1alpha1.MachineClassSpec{
			Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		}})).To(Succeed())

		networkReady := func(g Gomega) *metav1.Condition {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			return meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionNetworkReady)
		}
		Eventually(func(g Gomega) {
			c := networkReady(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonClassNotFound))
			g.Expect(c.Message).To(And(ContainSubstring("interface eth0"), ContainSubstring(netClass)))
		}).Should(Succeed())
		Expect(k8sClient.Get(ctx, key("late.e1"), &runtimev1alpha1.MachineInstance{})).To(Succeed())
		Expect(k8sClient.Get(ctx, key("late.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Get(ctx, key("late.e1.data"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Expect(vol.Status.AttachmentEpoch).To(BeZero(), "a pass that grants nothing takes no volume epoch")

		By("creating the class: its plugin is not registered")
		Expect(k8sClient.Create(ctx, &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: netClass},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: "late.test", HostFencing: networkingv1alpha1.HostFencingNotRequired}})).To(Succeed())
		Eventually(func(g Gomega) {
			c := networkReady(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonNoProvider))
			g.Expect(c.Message).To(And(ContainSubstring("interface eth0"), ContainSubstring("late.test")))
		}).Should(Succeed())
		Expect(k8sClient.Get(ctx, key("late.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))

		By("registering the plugin: its watch expands the Machine")
		plugin := register("late.test")
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("late.e1.eth0"), na).Should(Succeed())
		Expect(na.Spec.PluginRef).To(Equal(&runtimev1alpha1.NetworkPluginReference{Name: "late.test", UID: plugin.UID}))
		Eventually(k8sClient.Get).WithArguments(ctx, key("late.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(networkReady(g)).To(BeNil()) }).Should(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Expect(vol.Status.AttachmentEpoch).To(Equal(int64(1)))
	})

	// unfenced creates plugin name, declaring nothing, a class of it that
	// says nothing about host fencing, and a Machine with an interface of the
	// class and a volume, and waits until the Machine shows why it has no
	// grant.
	unfenced := func(name string) (*networkingv1alpha1.NetworkAttachmentClass, client.Client) {
		GinkgoHelper()
		pluginProvider := testenv.ProviderClient(testenv.RegisterNetworkPlugin(ctx, k8sClient, testenv.CentralConfig(), name, testenv.TestProvider), testenv.Scheme())
		DeferCleanup(func() error {
			return client.IgnoreNotFound(k8sClient.Delete(ctx, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: name}}))
		})
		class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: "unfenced-" + ns.Name}, Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: name}}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(deleteClass, class)
		Expect(k8sClient.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "unfenced-" + ns.Name}, Spec: computev1alpha1.MachineClassSpec{
			Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		}})).To(Succeed())
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "data"}, Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi"),
		}}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		Expect(k8sClient.Create(ctx, &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "unfenced-" + ns.Name},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: class.Name}}},
			Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}},
		}})).To(Succeed())

		networkReady := func(g Gomega) *metav1.Condition {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, key("web"), got)).To(Succeed())
			return meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionNetworkReady)
		}
		Eventually(func(g Gomega) {
			c := networkReady(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonHostFencingUnavailable))
			g.Expect(c.Message).To(And(ContainSubstring("interface eth0"), ContainSubstring(class.Name), ContainSubstring(name), ContainSubstring("NotRequired")))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
		}).WithTimeout(2 * time.Second).Should(Succeed())
		Expect(k8sClient.Get(ctx, key("web.e1.data"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Expect(vol.Status.AttachmentEpoch).To(BeZero(), "a pass that grants nothing takes no volume epoch")
		DeferCleanup(func() {
			Eventually(func(g Gomega) { g.Expect(networkReady(g)).To(BeNil()) }).Should(Succeed())
		})
		return class, pluginProvider
	}

	It("grants nothing of a class that requires host fencing until its plugin declares that it can cut off a lost host, and then at once", func() {
		_, pluginProvider := unfenced("unfenced.test")

		By("the provider declaring it: the plugin's watch, not the retry after a minute, expands the Machine")
		testenv.SetHostFencing(ctx, pluginProvider, "unfenced.test", true)
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), na).Should(Succeed())
		Expect(na.Spec.HostFencing).To(BeEmpty(), "the grant pins what the class says")
		Expect(na.Spec.RequiresHostFencing()).To(BeTrue())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Succeed())
	})

	It("grants of a plugin that cannot cut off a lost host once the class does not require host fencing", func() {
		class, _ := unfenced("optout.test")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(class), class)).To(Succeed())
		class.Spec.HostFencing = networkingv1alpha1.HostFencingNotRequired
		Expect(k8sClient.Update(ctx, class)).To(Succeed())
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), na).Should(Succeed())
		Expect(na.Spec.HostFencing).To(Equal(runtimev1alpha1.HostFencingNotRequired))
	})
})
