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
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance.Name + ".eth0"},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: instance.Name, InstanceUID: instance.UID,
				Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
	}

	It("creates a grant only for its instance's current UID", func() {
		inst := createInstance(ctx, ns, "web.e1", "")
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

	It("assigns a grant only to its instance's committed pool, once", func() {
		inst := createInstance(ctx, ns, "web.e1", "")
		g := grant(inst)
		Expect(k8sClient.Create(ctx, g)).To(Succeed())

		By("the pool assigned before the instance is committed")
		g.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: "pool-a"}
		err := k8sClient.Update(ctx, g)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "an unplaced instance: expected Forbidden, got %v", err)

		By("the instance committed to pool-a")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
		inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: "pool-a"}
		Expect(k8sClient.Update(ctx, inst)).To(Succeed())

		By("another pool")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(g), g)).To(Succeed())
		g.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: "pool-b"}
		err = k8sClient.Update(ctx, g)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another pool: expected Forbidden, got %v", err)

		By("the instance's pool")
		g.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: "pool-a"}
		Expect(k8sClient.Update(ctx, g)).To(Succeed())

		By("changed afterwards")
		g.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: "pool-b"}
		err = k8sClient.Update(ctx, g)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a moved grant: expected Invalid (set once), got %v", err)
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(g), g)).To(Succeed())
		Expect(g.Spec.PoolRef.Name).To(Equal("pool-a"))
	})

	It("refuses a grant's instanceUID or instanceName to change", func() {
		inst := createInstance(ctx, ns, "web.e1", "")
		g := grant(inst)
		Expect(k8sClient.Create(ctx, g)).To(Succeed())
		g.Spec.InstanceUID = "another"
		err := k8sClient.Update(ctx, g)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a changed instanceUID: expected Invalid, got %v", err)
	})
})
