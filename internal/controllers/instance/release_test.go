// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a released epoch", func() {
	ctx := context.Background()
	const hold = "test.ectobase.dev/hold"
	var ns *corev1.Namespace
	var m *computev1alpha1.Machine
	var class *computev1alpha1.MachineClass
	var inst *runtimev1alpha1.MachineInstance
	var grant *runtimev1alpha1.NetworkAttachment

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// status applies m's epoch, and its release if there is one, as the
	// lifecycle controller does.
	status := func(epoch int64, reason computev1alpha1.MachineReleaseReason) {
		GinkgoHelper()
		s := computeac.MachineStatus().WithEpoch(epoch)
		if reason != "" {
			s.WithRelease(computeac.MachineRelease().WithEpoch(epoch).WithReason(reason).WithSince(metav1.Now().Rfc3339Copy()))
		}
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(s)
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}
	// letGrantGo is the host's and the provider's part.
	letGrantGo := func() {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(grant), grant)).To(Succeed())
			grant.Finalizers = nil
			g.Expect(k8sClient.Update(ctx, grant)).To(Succeed())
		}).Should(Succeed())
	}
	gone := func(g Gomega, obj client.Object) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Satisfy(apierrors.IsNotFound))
	}
	terminating := func(g Gomega, obj client.Object) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
		g.Expect(obj.GetDeletionTimestamp()).NotTo(BeNil(), obj.GetName())
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "release-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		class = &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: ns.Name}, Spec: computev1alpha1.MachineClassSpec{
			Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
			Migration: &computev1alpha1.MachineClassMigration{Modes: []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}}}}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		m = &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: class.Name},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		inst, grant = &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), inst).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
			grant.Finalizers = append(grant.Finalizers, hold)
			g.Expect(k8sClient.Update(ctx, grant)).To(Succeed())
		}).Should(Succeed())
	})

	It("holds the Machine before its first epoch, and its instance from its create", func() {
		Expect(inst.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerGrants))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		Expect(m.Finalizers).To(ConsistOf(instance.FinalizerRelease))
	})

	It("deletes its instance and grants, makes none again, and keeps the instance for the next epoch to inherit from", func() {
		status(1, computev1alpha1.ReleaseReasonTerminated)
		Eventually(func(g Gomega) {
			terminating(g, inst)
			terminating(g, grant)
		}).Should(Succeed())

		By("the host letting go")
		letGrantGo()
		Eventually(func(g Gomega) { gone(g, grant) }).Should(Succeed())
		Consistently(func(g Gomega) {
			gone(g, grant)
			terminating(g, inst)
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("the next epoch, whose class is gone")
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		status(2, "")
		next := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), next).Should(Succeed())
		Expect(next.Spec.Class.Migration).To(HaveValue(HaveField("Modes", ConsistOf(runtimev1alpha1.MigrationModeOffline))))
		Eventually(func(g Gomega) { gone(g, inst) }).Should(Succeed())
	})

	It("deletes what a deleted Machine had, and lets its instance go also once the Machine is gone", func() {
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
			g.Expect(inst.DeletionTimestamp).To(BeNil(), "the lifecycle controller has not released it yet")
		}).WithTimeout(time.Second).Should(Succeed())
		status(1, computev1alpha1.ReleaseReasonDeleted)
		Eventually(func(g Gomega) {
			terminating(g, inst)
			terminating(g, grant)
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Finalizers = nil
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		letGrantGo()
		Eventually(func(g Gomega) { gone(g, inst) }).Should(Succeed())
	})

	It("makes an instance anew that somebody deleted, once its grants are gone", func() {
		old := inst.UID
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
		Eventually(func(g Gomega) { terminating(g, grant) }).Should(Succeed())
		Consistently(func(g Gomega) { terminating(g, inst) }).WithTimeout(time.Second).Should(Succeed())
		letGrantGo()
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.UID).NotTo(Equal(old))
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
			g.Expect(grant.Spec.InstanceUID).To(Equal(inst.UID))
			g.Expect(slices.Contains(grant.Finalizers, hold)).To(BeFalse())
		}).Should(Succeed())
	})
})
