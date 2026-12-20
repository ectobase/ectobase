// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Provider readiness reports (plan B PR.1; design §4.26): central serves
// them, named after the Host incarnation and the provider, with a status
// whose two conditions each writer applies under its own field manager,
// and immutable references.
var _ = Describe("host provider statuses", func() {
	ctx := envtest.Context()

	var report *runtimev1alpha1.HostProviderStatus
	BeforeEach(func() {
		uid := uuid.NewUUID()
		report = &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(uid, runtimev1alpha1.ProviderVolumePool, "ceph-a")},
			Spec: runtimev1alpha1.HostProviderStatusSpec{
				HostRef:     runtimev1alpha1.HostReference{Name: "host-1", UID: uid},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: "pool-uid"},
				Addresses:   []string{"192.0.2.1"},
			},
		}
		Expect(k8sClient.Create(ctx, report)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, report))).To(Succeed()) })
	})

	It("keeps each condition its writer applied, and tracks the spec's generation", func() {
		apply := func(manager, typ string, status metav1.ConditionStatus, reason string) {
			obj := runtimeac.HostProviderStatus(report.Name).WithStatus(runtimeac.HostProviderStatusStatus().
				WithObservedHostUID(report.Spec.HostRef.UID).WithObservedGeneration(report.Generation).
				WithConditions(metav1ac.Condition().WithType(typ).WithStatus(status).WithReason(reason).WithMessage(reason).
					WithLastTransitionTime(metav1.Now())))
			Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership)).To(Succeed())
		}
		apply("ready-writer", runtimev1alpha1.ConditionProviderReady, metav1.ConditionFalse, runtimev1alpha1.ReasonOutstandingHostFence)
		apply("integrity-writer", runtimev1alpha1.ConditionFenceIntegrityHealthy, metav1.ConditionTrue, "Healthy")

		got := &runtimev1alpha1.HostProviderStatus{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(report), got)).To(Succeed())
		Expect(meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(HaveField("Reason", runtimev1alpha1.ReasonOutstandingHostFence))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionFenceIntegrityHealthy)).To(BeTrue())
		Expect(got.Status.ObservedGeneration).To(Equal(got.Generation))

		By("a change of the addresses moves the generation on")
		got.Spec.Addresses = []string{"192.0.2.2"}
		Expect(k8sClient.Update(ctx, got)).To(Succeed())
		Expect(got.Generation).To(BeNumerically(">", got.Status.ObservedGeneration))
	})

	It("refuses another name, another Host incarnation's status, and a changed reference", func() {
		other := report.DeepCopy()
		other.ResourceVersion, other.Name = "", "host-1.volumepool.ceph-a"
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, other))).To(BeTrue(), "a name not derived from the references")

		got := &runtimev1alpha1.HostProviderStatus{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(report), got)).To(Succeed())
		got.Status.ObservedHostUID = "another-incarnation"
		Expect(apierrors.IsInvalid(k8sClient.Status().Update(ctx, got))).To(BeTrue(), "a status of another incarnation")

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(report), got)).To(Succeed())
		got.Spec.ProviderRef.UID = "another-pool"
		Expect(apierrors.IsInvalid(k8sClient.Update(ctx, got))).To(BeTrue(), "a changed providerRef")
	})
})
