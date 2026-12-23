// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The rules on host ranges as central serves them (M5 contracts, 12.1). How
// concurrent writes fare is the plugin's own test (internal/admission/hostranges).
var _ = Describe("the host ranges of a ComputeCell", func() {
	cell := func(ranges ...string) *computev1alpha1.ComputeCell {
		return &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{GenerateName: "cell-ranges-"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: ranges}}
	}
	create := func(ctx SpecContext, c *computev1alpha1.ComputeCell) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, c)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, c))).To(Succeed()) })
	}

	It("are canonical, no other cell's, and never change", func(ctx SpecContext) {
		a := cell("10.77.0.0/24", "fd77::/64")
		create(ctx, a)
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, cell("10.78.0.1/24")))).To(BeTrue(), "not canonical")
		err := k8sClient.Create(ctx, cell("10.78.0.0/24", "10.77.0.9/32"))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("overlaps 10.77.0.0/24 of cell " + a.Name)))

		a.Spec.HostRanges = append(a.Spec.HostRanges, "10.79.0.0/24")
		Expect(k8sClient.Update(ctx, a)).To(MatchError(ContainSubstring("immutable")))
	})

	It("hold no address of a Fence that stands for another cell, which the registration decides", func(ctx SpecContext) {
		late := cell("10.80.0.0/24")
		create(ctx, late)
		f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "ranges.e1", Labels: map[string]string{runtimev1alpha1.FenceCellLabel("cell-gone"): ""}},
			Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "ranges", UID: "m-ranges"}, Epoch: 1,
				Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: []string{"10.80.0.7"}, HostExclusionRequired: true}}
		Expect(k8sClient.Create(ctx, f)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, f))).To(Succeed()) })

		err := k8sClient.Create(ctx, cell("10.80.0.0/28"))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		late.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1", RegisteredAt: metav1.Now()}
		err = k8sClient.Status().Update(ctx, late)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("10.80.0.7")))

		Expect(k8sClient.Delete(ctx, f)).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, late)).To(Succeed())
	})
})
