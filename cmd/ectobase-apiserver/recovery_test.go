// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("recovery fields", func() {
	ctx := envtest.Context()

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "recovery-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	condition := func(t, reason string, status metav1.ConditionStatus) *metav1ac.ConditionApplyConfiguration {
		return metav1ac.Condition().WithType(t).WithStatus(status).WithReason(reason).WithMessage(reason).
			WithLastTransitionTime(metav1.Now())
	}

	It("never lets a Machine's epoch decrease, also when an apply would drop it", func() {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		epoch := func(manager string, status *computeac.MachineStatusApplyConfiguration) error {
			obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(status)
			return k8sClient.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership)
		}
		Expect(epoch("test-lifecycle", computeac.MachineStatus().WithEpoch(2))).To(Succeed())
		Expect(epoch("test-lifecycle", computeac.MachineStatus().WithEpoch(3))).To(Succeed(), "advancing")

		err := epoch("test-lifecycle", computeac.MachineStatus().WithEpoch(2))
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a lower epoch: expected Invalid, got %v", err)
		err = epoch("test-lifecycle", computeac.MachineStatus().
			WithConditions(condition(computev1alpha1.ConditionRecovery, computev1alpha1.ReasonRecovered, metav1.ConditionTrue)))
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "an apply by the epoch's owner that drops it: expected Invalid, got %v", err)
		Expect(epoch("test-instance-controller", computeac.MachineStatus().WithState(computev1alpha1.MachineStatePending))).
			To(Succeed(), "a manager that never owned the epoch leaves it alone")

		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(Equal(int64(3)))
	})

	It("takes the order to recover a Machine from an operator alone, not from whoever may edit it", func() {
		// A tenant's rights on Machines, and an operator's: the verb recover beside them.
		as := func(name string, verbs ...string) client.Client {
			for _, o := range []client.Object{
				&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}},
				&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}, Rules: []rbacv1.PolicyRule{{
					APIGroups: []string{computev1alpha1.GroupName}, Resources: []string{"machines", "machines/status"},
					Verbs: append(verbs, "get", "list", "watch", "create", "update", "patch", "delete")}}},
				&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
					Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: ns.Name, Name: name}},
					RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}},
			} {
				Expect(k8sClient.Create(ctx, o)).To(Succeed())
			}
			cfg := rest.CopyConfig(testEnv.GetRESTConfig())
			cfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + ns.Name + ":" + name}
			c, err := client.New(cfg, client.Options{Scheme: k8sClient.Scheme()})
			Expect(err).NotTo(HaveOccurred())
			return c
		}
		tenant, operator := as("tenant"), as("operator", "recover")
		machine := func(name string, annotations map[string]string) *computev1alpha1.Machine {
			return &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Annotations: annotations},
				Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}}}
		}
		order := func(c client.Client, epoch string) error {
			return c.Patch(ctx, machine("web", nil), client.RawPatch(types.MergePatchType,
				[]byte(`{"metadata":{"annotations":{"`+computev1alpha1.AnnotationRecover+`":`+epoch+`}}}`)))
		}
		stored := func() *computev1alpha1.Machine {
			m := &computev1alpha1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "web"}, m)).To(Succeed())
			return m
		}
		beForbidden := And(Satisfy(apierrors.IsForbidden), MatchError(ContainSubstring("it takes the verb recover on machines")))

		Eventually(func() error { return tenant.Create(ctx, machine("web", nil)) }).Should(Succeed(), "a tenant makes Machines")

		By("a tenant ordering it: on a change, on a create, and by an apply")
		Expect(order(tenant, `"1"`)).To(beForbidden)
		Expect(tenant.Create(ctx, machine("db", map[string]string{computev1alpha1.AnnotationRecover: "1"}))).To(beForbidden)
		Expect(tenant.Apply(ctx, computeac.Machine("web", ns.Name).WithAnnotations(map[string]string{computev1alpha1.AnnotationRecover: "1"}),
			client.FieldOwner("tenant"))).To(beForbidden)

		By("a tenant's status write, which carries the metadata too")
		m := stored()
		m.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
		_ = tenant.Status().Update(ctx, m)
		Expect(stored().Annotations).NotTo(HaveKey(computev1alpha1.AnnotationRecover))

		By("an operator ordering it")
		Eventually(func() error { return order(operator, `"1"`) }).Should(Succeed())

		By("the tenant editing the Machine meanwhile, and taking the order back, but not changing it")
		m = stored()
		m.Labels = map[string]string{"x": "y"}
		Expect(tenant.Update(ctx, m)).To(Succeed())
		Expect(stored().Annotations).To(HaveKeyWithValue(computev1alpha1.AnnotationRecover, "1"))
		Expect(order(tenant, `"2"`)).To(beForbidden)
		Expect(order(tenant, `null`)).To(Succeed())
		Expect(stored().Annotations).NotTo(HaveKey(computev1alpha1.AnnotationRecover))
	})

	It("keeps a ComputeCell's Lost condition through a whole-status update of its classes", func() {
		pool := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{GenerateName: "cell-"}}
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, pool)

		lost := computeac.ComputeCell(pool.Name).WithUID(pool.UID).WithStatus(computeac.ComputeCellStatus().
			WithConditions(condition(computev1alpha1.ConditionLost, computev1alpha1.ReasonLeaseExpired, metav1.ConditionTrue)))
		Expect(k8sClient.Status().Apply(ctx, lost, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())

		By("updating the classes as the capacity reporter does: the whole status, guarded by its resourceVersion")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool)).To(Succeed())
		stale := pool.DeepCopy()
		pool.Status.Classes = []computev1alpha1.CellClassStatus{{Name: "small", Allocatable: 2}}
		Expect(k8sClient.Status().Update(ctx, pool, client.FieldOwner("test-broker"))).To(Succeed())

		got := &computev1alpha1.ComputeCell{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), got)).To(Succeed())
		Expect(got.Status.Classes).To(HaveLen(1))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, computev1alpha1.ConditionLost)).To(BeTrue())

		By("refusing an update computed from a read that is no longer current")
		stale.Status.Classes = nil
		stale.Status.Conditions = nil
		err := k8sClient.Status().Update(ctx, stale, client.FieldOwner("test-broker"))
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "expected Conflict, got %v", err)
	})

	It("carries a class's recovery policy, and an instance's class recovery and previous cell", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "careful-"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Policy: computev1alpha1.RecoveryPolicyWait},
			},
		}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, class)
		got := &computev1alpha1.MachineClass{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(class), got)).To(Succeed())
		Expect(got.Spec.Recovery.Policy).To(Equal(computev1alpha1.RecoveryPolicyWait))

		bad := class.DeepCopy()
		bad.ObjectMeta = metav1.ObjectMeta{GenerateName: "careless-"}
		bad.Spec.Recovery.Policy = "Pray"
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, bad))).To(BeTrue())

		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2"},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"},
				Epoch:      2,
				Role:       runtimev1alpha1.RoleActive,
				Class: runtimev1alpha1.InstanceClass{Name: "careful",
					Recovery: &runtimev1alpha1.InstanceRecovery{Policy: runtimev1alpha1.RecoveryPolicyWait}},
				PreviousCellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
			},
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		gotInst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), gotInst)).To(Succeed())
		Expect(gotInst.Spec.Class.Recovery.Policy).To(Equal(runtimev1alpha1.RecoveryPolicyWait))
		Expect(*gotInst.Spec.PreviousCellRef).To(Equal(runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}))
	})
})
