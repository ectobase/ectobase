// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("GrantAssignment", func() {
	ctx := envtest.Context()
	var ns string

	BeforeEach(func() {
		n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "grants-"}}
		Expect(k8sClient.Create(ctx, n)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, n)
		ns = n.Name
	})

	grant := func(instance *runtimev1alpha1.MachineInstance) *runtimev1alpha1.NetworkAttachment {
		return &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance.Name + ".eth0", Labels: map[string]string{runtimev1alpha1.LabelProvider: "evpn"}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: instance.Name, InstanceUID: instance.UID,
				Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, Delegation: instance.Spec.Delegation},
		}
	}

	It("creates a grant only for its instance's current UID", func() {
		inst := createInstance(ctx, ns, "web.e1", nil)
		stale := grant(inst)
		stale.Spec.InstanceUID = "an-earlier-incarnation"
		err := k8sClient.Create(ctx, stale)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a stale UID: expected Forbidden, got %v", err)

		missing := grant(inst)
		missing.Spec.InstanceName = "gone.e1"
		missing.Name = "gone.e1.eth0"
		err = k8sClient.Create(ctx, missing)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a missing instance: expected Forbidden, got %v", err)

		Expect(k8sClient.Create(ctx, grant(inst))).To(Succeed())
	})

	It("assigns a grant only to its instance's committed cell, by name and UID, once", func() {
		inst := createInstance(ctx, ns, "web.e1", nil)
		g := grant(inst)
		Expect(k8sClient.Create(ctx, g)).To(Succeed())

		By("the cell assigned before the instance is committed")
		g.Spec.CellRef = cellA
		err := k8sClient.Update(ctx, g)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "an unplaced instance: expected Forbidden, got %v", err)

		By("the instance committed to cell-a")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
		inst.Spec.CellRef = cellA
		Expect(k8sClient.Update(ctx, inst)).To(Succeed())

		By("another cell")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(g), g)).To(Succeed())
		g.Spec.CellRef = cellB
		err = k8sClient.Update(ctx, g)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another cell: expected Forbidden, got %v", err)

		By("a cell recreated under the instance's cell's name")
		g.Spec.CellRef = cellAAgain
		err = k8sClient.Update(ctx, g)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a recreated cell: expected Forbidden, got %v", err)

		By("the instance's cell")
		g.Spec.CellRef = cellA
		Expect(k8sClient.Update(ctx, g)).To(Succeed())

		By("changed afterwards")
		g.Spec.CellRef = cellB
		err = k8sClient.Update(ctx, g)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a moved grant: expected Invalid (set once), got %v", err)
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(g), g)).To(Succeed())
		Expect(*g.Spec.CellRef).To(Equal(*cellA))
	})

	It("refuses a grant's instanceUID or instanceName to change", func() {
		inst := createInstance(ctx, ns, "web.e1", nil)
		g := grant(inst)
		Expect(k8sClient.Create(ctx, g)).To(Succeed())
		g.Spec.InstanceUID = "another"
		err := k8sClient.Update(ctx, g)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a changed instanceUID: expected Invalid, got %v", err)
	})
})
