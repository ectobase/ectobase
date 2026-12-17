// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("NetworkAttachmentClass", func() {
	ctx := envtest.Context()

	It("is served cluster-scoped, compiles its selectors, and keeps its plugin", func() {
		c := &networkingv1alpha1.NetworkAttachmentClass{
			ObjectMeta: metav1.ObjectMeta{Name: "nac-served"},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{
				Plugin:    "evpn.ectobase.dev",
				Selectors: []networkingv1alpha1.NetworkPluginSelector{{CEL: &networkingv1alpha1.CELSelector{Expression: `plugin.name == "evpn.ectobase.dev"`}}},
			},
		}
		Expect(k8sClient.Create(ctx, c)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, c)

		bad := c.DeepCopy()
		bad.ResourceVersion, bad.Name = "", "nac-bad"
		bad.Spec.Selectors[0].CEL.Expression = "plugin.name"
		err := k8sClient.Create(ctx, bad)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("must evaluate to bool"))

		got := &networkingv1alpha1.NetworkAttachmentClass{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(c), got)).To(Succeed())
		got.Spec.Plugin = "routed.test"
		Expect(apierrors.IsInvalid(k8sClient.Update(ctx, got))).To(BeTrue())

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(c), got)).To(Succeed())
		got.Spec.LiveMigration = true
		Expect(k8sClient.Update(ctx, got)).To(Succeed())
	})
})
