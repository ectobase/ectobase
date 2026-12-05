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

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Host", func() {
	ctx := envtest.Context()

	newHost := func() *runtimev1alpha1.Host {
		return &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "host-",
				Labels:       map[string]string{runtimev1alpha1.LabelPool: "pool-a"},
			},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
			}},
		}
	}

	It("is cluster-scoped, has a status subresource, and tracks its spec generation", func() {
		h := newHost()
		Expect(k8sClient.Create(ctx, h)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, h)
		Expect(h.Namespace).To(BeEmpty())
		Expect(h.Generation).To(Equal(int64(1)))

		By("updating the spec")
		h.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("8")
		Expect(k8sClient.Update(ctx, h)).To(Succeed())
		Expect(h.Generation).To(Equal(int64(2)), "a spec update bumps the generation")

		By("updating the status")
		h.Status.Conditions = []metav1.Condition{{
			Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
			LastTransitionTime: metav1.Now(), ObservedGeneration: h.Generation,
		}}
		Expect(k8sClient.Status().Update(ctx, h)).To(Succeed())

		got := &runtimev1alpha1.Host{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(h), got)).To(Succeed())
		Expect(got.Status.Conditions).To(HaveLen(1))
		Expect(got.Generation).To(Equal(int64(2)), "a status update does not bump the generation")
		Expect(got.Spec.Resources.Cpu().String()).To(Equal("8"))
		Expect(got.Spec.Resources.Memory().String()).To(Equal("8Gi"))
	})

	It("rejects a Host whose name is not a DNS label", func() {
		for _, name := range []string{strings.Repeat("a", 64), "host.example"} {
			h := newHost()
			h.GenerateName, h.Name = "", name
			err := k8sClient.Create(ctx, h)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "name %q: expected Invalid, got %v", name, err)
		}
	})

	It("rejects a Host without positive cpu and memory, or with other resources", func() {
		invalid := map[string]func(r corev1.ResourceList){
			"no cpu":           func(r corev1.ResourceList) { delete(r, corev1.ResourceCPU) },
			"zero memory":      func(r corev1.ResourceList) { r[corev1.ResourceMemory] = resource.MustParse("0") },
			"unknown resource": func(r corev1.ResourceList) { r["nvidia.com/gpu"] = resource.MustParse("1") },
		}
		for name, mutate := range invalid {
			h := newHost()
			mutate(h.Spec.Resources)
			err := k8sClient.Create(ctx, h)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%s: expected Invalid, got %v", name, err)
		}

		By("rejecting an update that zeroes the cpu")
		h := newHost()
		Expect(k8sClient.Create(ctx, h)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, h)
		h.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("0")
		err := k8sClient.Update(ctx, h)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
	})
})
