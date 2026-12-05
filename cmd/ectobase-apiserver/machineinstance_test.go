// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("MachineInstance", func() {
	ctx := envtest.Context()

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{}
		ns.GenerateName = "testns-"
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, ns)).To(Succeed()) })
	})

	It("bumps metadata.generation on spec updates only", func() {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web"},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			},
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		Expect(inst.Generation).To(Equal(int64(1)), "a new instance starts at generation 1")

		By("updating the spec")
		inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: "a"}
		Expect(k8sClient.Update(ctx, inst)).To(Succeed())
		Expect(inst.Generation).To(Equal(int64(2)), "a spec update bumps the generation")

		By("updating the status")
		inst.Status.Conditions = []metav1.Condition{{
			Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonScheduled,
			LastTransitionTime: metav1.Now(), ObservedGeneration: inst.Generation,
		}}
		Expect(k8sClient.Status().Update(ctx, inst)).To(Succeed())

		got := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), got)).To(Succeed())
		Expect(got.Status.Conditions).To(HaveLen(1))
		Expect(got.Generation).To(Equal(int64(2)), "a status update does not bump the generation")
	})
})
