// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance controller", func() {
	ctx := context.Background()

	var (
		ns *corev1.Namespace
		m  *computev1alpha1.Machine
	)

	key := func(name string) client.ObjectKey {
		return client.ObjectKey{Namespace: ns.Name, Name: name}
	}

	updateMachine := func(mutate func(*computev1alpha1.Machine)) {
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			mutate(m)
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)

		m = &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-0"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Interfaces: []computev1alpha1.MachineInterface{
					{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
					{Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
				},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "web-0-root"}},
					{Name: "scratch", EmptyDisk: &computev1alpha1.EmptyDiskSource{}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
	})

	It("expands a Machine into its epoch-1 instance and grants", func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())
		Expect(inst.Spec.Epoch).To(Equal(int64(1)))
		Expect(inst.Spec.MachineRef.UID).To(Equal(m.UID))
		Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMachineUID, string(m.UID)))
		Expect(metav1.IsControlledBy(inst, m)).To(BeTrue())

		for _, name := range []string{"web-0.e1.eth0", "web-0.e1.eth1"} {
			na := &runtimev1alpha1.NetworkAttachment{}
			Eventually(k8sClient.Get).WithArguments(ctx, key(name), na).Should(Succeed())
			Expect(na.Spec.ClassName).To(Equal("evpn"))
			Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, "evpn"))
			Expect(metav1.IsControlledBy(na, inst)).To(BeTrue())
		}

		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.root"), va).Should(Succeed())
		Expect(va.Spec.VolumeRef.Name).To(Equal("web-0-root"))
		Expect(metav1.IsControlledBy(va, inst)).To(BeTrue())
		Expect(k8sClient.Get(ctx, key("web-0.e1.scratch"), &runtimev1alpha1.VolumeAttachment{})).
			To(Satisfy(apierrors.IsNotFound), "emptyDisk volumes get no grant")

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
		}).Should(Succeed())
	})

	It("owns the instance spec under its field manager", func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())

		var entry *metav1.ManagedFieldsEntry
		for i := range inst.ManagedFields {
			if inst.ManagedFields[i].Manager == instance.FieldManager {
				entry = &inst.ManagedFields[i]
			}
		}
		Expect(entry).NotTo(BeNil(), "no managedFields entry for %s", instance.FieldManager)
		Expect(entry.Operation).To(Equal(metav1.ManagedFieldsOperationApply))
		Expect(entry.FieldsV1.GetRawString()).To(ContainSubstring(`"f:spec"`))
	})

	It("re-creates a deleted grant", func() {
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth0"), na).Should(Succeed())
		oldUID := na.UID

		Expect(k8sClient.Delete(ctx, na)).To(Succeed())

		Eventually(func(g Gomega) {
			fresh := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.eth0"), fresh)).To(Succeed())
			g.Expect(fresh.UID).NotTo(Equal(oldUID))
		}).Should(Succeed())
	})

	It("prunes the grant of a removed interface and keeps the rest", func() {
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth1"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

		updateMachine(func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = m.Spec.Interfaces[:1]
		})

		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth1"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound))
		Consistently(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Interfaces).To(HaveLen(1))
		}).Should(Succeed())
	})

	It("leaves fields owned by other managers untouched", func() {
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())

		By("letting a different field manager (standing in for the scheduler) set poolRef")
		placement := runtimeac.MachineInstance("web-0.e1", ns.Name).
			WithSpec(runtimeac.MachineInstanceSpec().
				WithPoolRef(runtimeac.LocalObjectReference().WithName("pool-a")))
		Expect(k8sClient.Apply(ctx, placement, client.FieldOwner("test-scheduler"))).To(Succeed())

		By("forcing a reconcile that rewrites the instance spec")
		updateMachine(func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: "eth2", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
		})
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth2"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Interfaces).To(HaveLen(3))
		}).Should(Succeed())
		Expect(inst.Spec.PoolRef).NotTo(BeNil())
		Expect(inst.Spec.PoolRef.Name).To(Equal("pool-a"))
	})

	It("does not adopt the instance of an earlier incarnation", func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())
		oldUID := m.UID

		By("deleting the Machine; envtest has no garbage collector, so its instance stays")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}).
			Should(Satisfy(apierrors.IsNotFound))

		By("re-creating a Machine with the same name")
		m2 := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-0"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Interfaces: []computev1alpha1.MachineInterface{
					{Name: "eth9", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, m2)).To(Succeed())

		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.MachineRef.UID).To(Equal(oldUID), "old instance must not be adopted")
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.eth9"), &runtimev1alpha1.NetworkAttachment{})).
				To(Satisfy(apierrors.IsNotFound))
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m2), m2)).To(Succeed())
			g.Expect(m2.Status.Epoch).To(BeZero())
		}, 3*time.Second, 200*time.Millisecond).Should(Succeed())

		By("once the old instance is gone, the new Machine is expanded")
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
		Eventually(func(g Gomega) {
			fresh := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), fresh)).To(Succeed())
			g.Expect(fresh.Spec.MachineRef.UID).To(Equal(m2.UID))
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth9"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
	})
})
