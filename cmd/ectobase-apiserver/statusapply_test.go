// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Status applies own what they write: the status subresource keeps the
// request's managedFields and uid (see go.opendefense.cloud/kit's status
// strategy). Every status writer relies on both.
var _ = Describe("status applies", func() {
	ctx := envtest.Context()
	const manager = "test-status-writer"

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "statusapply-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	create := func(name string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web"},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleAssignment,
				Delegation: testenv.DelegatedRange(1),
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			},
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		return inst
	}
	ready := func() *metav1ac.ConditionApplyConfiguration {
		return metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
			WithReason("Running").WithMessage("running").WithObservedGeneration(1).WithLastTransitionTime(metav1.Now())
	}
	apply := func(obj *runtimeac.MachineInstanceApplyConfiguration) error {
		return k8sClient.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership)
	}
	get := func(inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
		got := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), got)).To(Succeed())
		return got
	}

	It("removes a status field the same manager no longer applies", func() {
		inst := create("web.e1")
		Expect(apply(runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().
				WithHost("host-1").
				WithState(runtimev1alpha1.InstanceStateRunning).
				WithConditions(ready())))).To(Succeed())

		got := get(inst)
		Expect(got.Status.Host).To(Equal("host-1"))
		var entry *metav1.ManagedFieldsEntry
		for i := range got.ManagedFields {
			if e := &got.ManagedFields[i]; e.Manager == manager && e.Subresource == "status" {
				entry = e
			}
		}
		Expect(entry).NotTo(BeNil(), "the status apply records a managedFields entry for its manager")
		Expect(entry.FieldsV1.GetRawString()).NotTo(ContainSubstring(`"f:spec"`), "a status apply owns no spec field")

		By("applying again without the host and the condition")
		Expect(apply(runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().WithState(runtimev1alpha1.InstanceStateStopped)))).To(Succeed())

		got = get(inst)
		Expect(got.Status.State).To(Equal(runtimev1alpha1.InstanceStateStopped))
		Expect(got.Status.Host).To(BeEmpty())
		Expect(got.Status.Conditions).To(BeEmpty())
	})

	It("rejects a status apply with the uid of a deleted instance re-created under its name", func() {
		inst := create("web.e1")
		stale := inst.UID
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}))
		}).Should(BeTrue())
		inst = create("web.e1")
		Expect(inst.UID).NotTo(Equal(stale))

		err := apply(runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(stale).
			WithStatus(runtimeac.MachineInstanceStatus().WithHost("host-1")))
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected 422 for the immutable uid, got %v", err)
		Expect(get(inst).Status.Host).To(BeEmpty())

		By("rejecting it once the instance is gone, too")
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}))
		}).Should(BeTrue())
		err = apply(runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().WithHost("host-1")))
		Expect(apierrors.IsNotFound(err) || apierrors.IsConflict(err)).To(BeTrue(), "got %v", err)
	})

	It("ignores the spec and metadata of a status apply", func() {
		inst := create("web.e1")
		Expect(apply(runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithLabels(map[string]string{"injected": "x"}).
			WithFinalizers("example.com/injected").
			WithSpec(runtimeac.MachineInstanceSpec().WithEpoch(9)).
			WithStatus(runtimeac.MachineInstanceStatus().WithHost("host-1")))).To(Succeed())

		got := get(inst)
		Expect(got.Status.Host).To(Equal("host-1"))
		Expect(got.Spec.Epoch).To(Equal(int64(1)))
		Expect(got.Labels).NotTo(HaveKey("injected"))
		Expect(got.Finalizers).To(BeEmpty())
		Expect(got.Generation).To(Equal(int64(1)))
	})
})
