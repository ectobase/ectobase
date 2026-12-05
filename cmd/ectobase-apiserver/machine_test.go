// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Machine", func() {
	ctx := envtest.Context()

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{}
		ns.GenerateName = "testns-"
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, ns)).To(Succeed()) })
	})

	It("creates, reads, updates status, and deletes a Machine", func() {
		By("creating a Machine with Power=On")
		m := &computev1alpha1.Machine{}
		m.Namespace = ns.Name
		m.GenerateName = "test-"
		m.Spec.Power = computev1alpha1.PowerOn
		m.Spec.MachineClassRef = computev1alpha1.LocalObjectReference{Name: "small"}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		By("reading it back with the spec intact")
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Spec.Power).To(Equal(computev1alpha1.PowerOn))

		By("updating status via the /status subresource")
		got.Status.State = computev1alpha1.MachineStateRunning
		Expect(k8sClient.Status().Update(ctx, got)).To(Succeed())

		By("confirming status persisted and spec is unchanged")
		after := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), after)).To(Succeed())
		Expect(after.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
		Expect(after.Spec.Power).To(Equal(computev1alpha1.PowerOn))

		By("deleting it")
		Expect(k8sClient.Delete(ctx, after)).To(Succeed())
		err := k8sClient.Get(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{})
		Expect(err).To(HaveOccurred())
	})

	It("rejects an invalid Machine", func() {
		m := &computev1alpha1.Machine{}
		m.Namespace = ns.Name
		m.GenerateName = "invalid-"
		m.Spec.Interfaces = []computev1alpha1.MachineInterface{
			{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
			{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
		}
		err := k8sClient.Create(ctx, m)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
	})

	It("rejects a Machine naming one Volume twice, on create and on update", func() {
		m := &computev1alpha1.Machine{}
		m.Namespace = ns.Name
		m.GenerateName = "twice-"
		m.Spec.MachineClassRef = computev1alpha1.LocalObjectReference{Name: "small"}
		m.Spec.Volumes = []computev1alpha1.MachineVolume{
			{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"}},
			{Name: "again", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"}},
		}
		err := k8sClient.Create(ctx, m)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)

		m.Spec.Volumes = m.Spec.Volumes[:1]
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{
			Name: "again", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"},
		})
		err = k8sClient.Update(ctx, m)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
	})

	It("rejects a Machine whose name is not a DNS label", func() {
		m := &computev1alpha1.Machine{}
		m.Namespace = ns.Name
		m.Name = strings.Repeat("a", 70)
		err := k8sClient.Create(ctx, m)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
	})

	It("serves cluster-scoped MachineClasses and validates them", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "class-"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, class)

		invalid := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "class-"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		err := k8sClient.Create(ctx, invalid)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
	})

	It("lets a pool report its capacity through the status subresource", func() {
		pool := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{GenerateName: "pool-"}}
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, pool)

		status := computeac.MachinePool(pool.Name).WithStatus(computeac.MachinePoolStatus().WithClasses(
			computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(3).WithAllocated(1)))
		Expect(k8sClient.Status().Apply(ctx, status, client.FieldOwner("test-pool"))).To(Succeed())

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool)).To(Succeed())
		Expect(pool.Status.Classes).To(ConsistOf(computev1alpha1.MachinePoolClassStatus{Name: "small", Allocatable: 3, Allocated: 1}))
	})
})
