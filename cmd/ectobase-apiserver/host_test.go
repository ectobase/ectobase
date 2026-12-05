// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Host", func() {
	ctx := envtest.Context()

	It("is cluster-scoped, has a status subresource, and tracks its spec generation", func() {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "host-",
				Labels:       map[string]string{runtimev1alpha1.LabelPool: "pool-a"},
			},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
			}},
		}
		Expect(k8sClient.Create(ctx, h)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, h)
		Expect(h.Namespace).To(BeEmpty())
		Expect(h.Generation).To(Equal(int64(1)))

		h.Status.Conditions = []metav1.Condition{{
			Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
			LastTransitionTime: metav1.Now(), ObservedGeneration: h.Generation,
		}}
		Expect(k8sClient.Status().Update(ctx, h)).To(Succeed())

		got := &runtimev1alpha1.Host{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(h), got)).To(Succeed())
		Expect(got.Status.Conditions).To(HaveLen(1))
		Expect(got.Generation).To(Equal(int64(1)), "a status update does not bump the generation")
		Expect(got.Spec.Resources.Memory().String()).To(Equal("8Gi"))
	})
})
