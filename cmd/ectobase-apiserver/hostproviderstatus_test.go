// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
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
		pool := &storagev1alpha1.VolumePool{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "ceph-a"}, pool)).To(Succeed())
		report = &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", uid, runtimev1alpha1.ProviderVolumePool, pool.UID)},
			Spec: runtimev1alpha1.HostProviderStatusSpec{
				HostRef:     runtimev1alpha1.HostReference{Name: "host-1", UID: uid, Generation: "x"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: pool.UID},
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
			Expect(provider.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership)).To(Succeed())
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
		Expect(apierrors.IsInvalid(provider.Status().Update(ctx, got))).To(BeTrue(), "a status of another incarnation")

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(report), got)).To(Succeed())
		got.Spec.ProviderRef.UID = "another-pool"
		Expect(apierrors.IsInvalid(k8sClient.Update(ctx, got))).To(BeTrue(), "a changed providerRef")
	})
})

// A provider recreated under its name has a new UID, so its reports are
// new objects: a report of the predecessor neither blocks nor stands in for
// them (user decision 2026-12-20; plan B PR.1).
var _ = Describe("a recreated provider's reports", func() {
	ctx := envtest.Context()

	It("never collide with its predecessor's", func() {
		host := uuid.NewUUID()
		report := func(poolUID types.UID) *runtimev1alpha1.HostProviderStatus {
			return &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, runtimev1alpha1.ProviderVolumePool, poolUID)},
				Spec: runtimev1alpha1.HostProviderStatusSpec{
					HostRef:     runtimev1alpha1.HostReference{Name: "host-1", UID: host, Generation: "x"},
					ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: poolUID},
				},
			}
		}
		old, recreated := report(uuid.NewUUID()), report(uuid.NewUUID())
		Expect(k8sClient.Create(ctx, old)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, old))).To(Succeed()) })
		Expect(k8sClient.Create(ctx, recreated)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, recreated))).To(Succeed()) })
		Expect(old.Name).NotTo(Equal(recreated.Name))

		By("the predecessor's name with the new UID is no report")
		squat := report(recreated.Spec.ProviderRef.UID)
		squat.Name = old.Name
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, squat))).To(BeTrue())
	})
})
