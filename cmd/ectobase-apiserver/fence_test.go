// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("fences", func() {
	ctx := context.Background()

	var (
		ns    *corev1.Namespace
		fence *runtimev1alpha1.Fence
	)
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fence-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		fence = &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, 1)},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"},
				Epoch:      1,
				Reason:     runtimev1alpha1.FenceReasonHostLost,
				Network:    &runtimev1alpha1.FenceNetwork{MachineUID: "m-uid", Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 1}}}}},
				Volumes:    []runtimev1alpha1.FenceVolume{{VolumeUID: "v-uid", UpToEpoch: 3, Pool: "vpool-a"}},
				Enforcers:  []string{"evpn", runtimev1alpha1.VolumePoolEnforcer("vpool-a")},
			},
		}
		Expect(k8sClient.Create(ctx, fence)).To(Succeed())
	})

	It("serves namespaced Fences in central and keeps their spec as created", func() {
		changed := fence.DeepCopy()
		changed.Spec.Volumes[0].UpToEpoch = 4
		err := k8sClient.Update(ctx, changed)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "raising a volume's fenced epoch: expected Invalid, got %v", err)

		got := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fence), got)).To(Succeed())
		Expect(got.Spec.Volumes[0].UpToEpoch).To(Equal(int64(3)))
	})

	It("takes the confirmation of a lost host's exclusion from an operator alone, not from whoever may update it", func() {
		name := ns.Name + "-manager"
		sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}}
		// The rights of central's controller manager on Fences.
		role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}, Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{runtimev1alpha1.GroupName}, Resources: []string{"*"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}}}}
		for _, o := range []client.Object{sa, role, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: ns.Name, Name: name}},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}}} {
			Expect(k8sClient.Create(ctx, o)).To(Succeed())
		}
		as := rest.CopyConfig(admin)
		as.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + ns.Name + ":" + name}
		manager, err := client.New(as, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())

		set := func(c client.Client, evidence string) error {
			return c.Patch(ctx, fence.DeepCopy(), client.RawPatch(types.MergePatchType,
				[]byte(`{"metadata":{"annotations":{"`+runtimev1alpha1.AnnotationHostExclusionConfirmed+`":`+evidence+`}}}`)))
		}
		Eventually(func() error {
			return manager.Patch(ctx, fence.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"x":"y"}}}`)))
		}).Should(Succeed(), "it may update the Fence")
		beForbidden := Satisfy(apierrors.IsForbidden)
		Expect(set(manager, `"off"`)).To(beForbidden)
		Expect(set(provider, `"off"`)).To(beForbidden)
		Expect(apierrors.IsInvalid(set(k8sClient, `""`))).To(BeTrue(), "without evidence")
		Expect(set(k8sClient, `"powered off, ticket 7"`)).To(Succeed())
		Expect(set(manager, `null`)).To(beForbidden)

		By("a status write, which carries the metadata too")
		got := &runtimev1alpha1.Fence{}
		Expect(manager.Get(ctx, client.ObjectKeyFromObject(fence), got)).To(Succeed())
		got.Annotations[runtimev1alpha1.AnnotationHostExclusionConfirmed] = "forged"
		_ = manager.Status().Update(ctx, got)
		Expect(manager.Get(ctx, client.ObjectKeyFromObject(fence), got)).To(Succeed())
		Expect(got.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationHostExclusionConfirmed, "powered off, ticket 7"))

		By("the order to lift it by force, which says who gave it")
		order := func(c client.Client, epoch string) error {
			return c.Patch(ctx, &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: fence.Name}}, client.RawPatch(types.MergePatchType,
				fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%s,%q:"somebody else"}}}`, runtimev1alpha1.AnnotationForceLift, epoch, runtimev1alpha1.AnnotationForceLiftBy)))
		}
		Expect(order(manager, `"1"`)).To(beForbidden)
		Expect(order(provider, `"1"`)).To(beForbidden)
		Expect(apierrors.IsInvalid(order(k8sClient, `"2"`))).To(BeTrue(), "of another epoch")
		Expect(order(k8sClient, `"1"`)).To(Succeed())
		forced := &runtimev1alpha1.Fence{}
		Expect(manager.Get(ctx, client.ObjectKeyFromObject(fence), forced)).To(Succeed())
		Expect(forced.Annotations[runtimev1alpha1.AnnotationForceLiftBy]).NotTo(Or(BeEmpty(), Equal("somebody else")))
		by := forced.Annotations[runtimev1alpha1.AnnotationForceLiftBy]
		controllerutil.AddFinalizer(forced, "test.ectobase.dev/held")
		Expect(manager.Update(ctx, forced)).To(Succeed(), "the controllers leave the order")
		Expect(forced.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationForceLiftBy, by))
		controllerutil.RemoveFinalizer(forced, "test.ectobase.dev/held")
		Expect(manager.Update(ctx, forced)).To(Succeed())
		Expect(order(k8sClient, `null`)).To(Succeed())
		Expect(manager.Get(ctx, client.ObjectKeyFromObject(fence), forced)).To(Succeed())
		Expect(forced.Annotations).NotTo(HaveKey(runtimev1alpha1.AnnotationForceLiftBy))

		By("a Fence created with it")
		confirmed := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, 2), Annotations: got.Annotations}, Spec: *fence.Spec.DeepCopy()}
		confirmed.Spec.Epoch, confirmed.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 2, 2
		Expect(manager.Create(ctx, confirmed)).To(beForbidden)
	})

	It("merges each enforcer's own entry and the Complete condition", func() {
		report := func(enforcer string, phase runtimev1alpha1.FenceEnforcerPhase) {
			obj := runtimeac.Fence(fence.Name, ns.Name).WithUID(fence.UID).WithStatus(runtimeac.FenceStatus().
				WithEnforcers(runtimeac.FenceEnforcerStatus().WithName(enforcer).WithPhase(phase).WithMessage(string(phase)).WithObservedGeneration(1)))
			Expect(provider.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(enforcer)),
				client.ForceOwnership)).To(Succeed())
		}
		report("evpn", runtimev1alpha1.FenceEnforcerEnforced)
		report(runtimev1alpha1.VolumePoolEnforcer("vpool-a"), runtimev1alpha1.FenceEnforcerFailed)
		report(runtimev1alpha1.VolumePoolEnforcer("vpool-a"), runtimev1alpha1.FenceEnforcerEnforced)
		complete := runtimeac.Fence(fence.Name, ns.Name).WithUID(fence.UID).WithStatus(runtimeac.FenceStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonEnforced).WithMessage("done").WithLastTransitionTime(metav1.Now())))
		Expect(k8sClient.Status().Apply(ctx, complete, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())

		got := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fence), got)).To(Succeed())
		Expect(got.Status.Enforcers).To(ConsistOf(
			runtimev1alpha1.FenceEnforcerStatus{Name: "evpn", Phase: runtimev1alpha1.FenceEnforcerEnforced, Message: "Enforced", ObservedGeneration: 1},
			runtimev1alpha1.FenceEnforcerStatus{Name: "volumepool/vpool-a", Phase: runtimev1alpha1.FenceEnforcerEnforced, Message: "Enforced", ObservedGeneration: 1},
		))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionComplete)).To(BeTrue())
		Expect(got.Spec.Enforcers).To(HaveLen(2), "a status apply keeps the spec")
	})

	It("refuses Complete until every enforcer it names reports Enforced, and keeps it so", func() {
		report := func(enforcer string, phase runtimev1alpha1.FenceEnforcerPhase) error {
			obj := runtimeac.Fence(fence.Name, ns.Name).WithUID(fence.UID).WithStatus(runtimeac.FenceStatus().
				WithEnforcers(runtimeac.FenceEnforcerStatus().WithName(enforcer).WithPhase(phase).WithMessage(string(phase)).WithObservedGeneration(1)))
			return provider.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(enforcer)), client.ForceOwnership)
		}
		complete := func() error {
			obj := runtimeac.Fence(fence.Name, ns.Name).WithUID(fence.UID).WithStatus(runtimeac.FenceStatus().
				WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
					WithReason(runtimev1alpha1.ReasonEnforced).WithMessage("done").WithLastTransitionTime(metav1.Now())))
			return k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)
		}

		err := complete()
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "no enforcer reported: expected Invalid, got %v", err)
		Expect(report("evpn", runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
		err = complete()
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "one enforcer missing: expected Invalid, got %v", err)
		Expect(report(runtimev1alpha1.VolumePoolEnforcer("vpool-a"), runtimev1alpha1.FenceEnforcerFailed)).To(Succeed())
		err = complete()
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "one enforcer Failed: expected Invalid, got %v", err)

		Expect(report(runtimev1alpha1.VolumePoolEnforcer("vpool-a"), runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
		Expect(complete()).To(Succeed())

		By("an enforcer's entry cannot fall back once the Fence is Complete")
		err = report(runtimev1alpha1.VolumePoolEnforcer("vpool-a"), runtimev1alpha1.FenceEnforcerFailed)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
		got := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fence), got)).To(Succeed())
		Expect(runtimev1alpha1.EnforcerStatus(got, runtimev1alpha1.VolumePoolEnforcer("vpool-a")).Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
	})

	It("counts what an enforcer says for the spec it read, and takes nothing back once Complete, also while it is deleted", func() {
		pool := runtimev1alpha1.VolumePoolEnforcer("vpool-a")
		report := func(enforcer string, phase runtimev1alpha1.FenceEnforcerPhase, observed int64) error {
			obj := runtimeac.Fence(fence.Name, ns.Name).WithUID(fence.UID).WithStatus(runtimeac.FenceStatus().
				WithEnforcers(runtimeac.FenceEnforcerStatus().WithName(enforcer).WithPhase(phase).WithObservedGeneration(observed)))
			return provider.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(enforcer)), client.ForceOwnership)
		}
		complete := func(message string) error {
			obj := runtimeac.Fence(fence.Name, ns.Name).WithUID(fence.UID).WithStatus(runtimeac.FenceStatus().
				WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
					WithReason(runtimev1alpha1.ReasonEnforced).WithMessage(message).WithLastTransitionTime(metav1.Now())))
			return k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)
		}
		update := func(change func(*runtimev1alpha1.Fence)) (*runtimev1alpha1.Fence, error) {
			f := &runtimev1alpha1.Fence{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fence), f)).To(Succeed())
			change(f)
			return f, k8sClient.Update(ctx, f)
		}
		invalid := Satisfy(apierrors.IsInvalid)
		enforced, failed := runtimev1alpha1.FenceEnforcerEnforced, runtimev1alpha1.FenceEnforcerFailed

		Expect(fence.Generation).To(Equal(int64(1)))
		Expect(report("evpn", enforced, 2)).To(invalid, "of a spec that is not there")
		Expect(report("evpn", enforced, 1)).To(Succeed())

		By("the Fence growing")
		f, err := update(func(f *runtimev1alpha1.Fence) { f.Labels = map[string]string{"x": "y"} })
		Expect(err).NotTo(HaveOccurred())
		Expect(f.Generation).To(Equal(int64(1)), "a label is not the spec")
		f, err = update(func(f *runtimev1alpha1.Fence) { f.Spec.HostExclusionRequired = true })
		Expect(err).NotTo(HaveOccurred())
		Expect(f.Generation).To(Equal(int64(2)))

		By("a pass that read the Fence before that, and reports only now")
		Expect(report(pool, enforced, 1)).To(Succeed())
		Expect(complete("early")).To(invalid, "both entries are about the older spec")

		By("two passes that overlap: the older one reports last")
		Expect(report("evpn", failed, 2)).To(Succeed())
		Expect(report("evpn", enforced, 1)).To(invalid)
		Expect(report("evpn", enforced, 2)).To(Succeed())
		Expect(complete("early")).To(invalid, "one entry is about the older spec")
		Expect(report(pool, enforced, 2)).To(Succeed())
		Expect(complete("done")).To(Succeed())

		By("growing once it is Complete")
		_, err = update(func(f *runtimev1alpha1.Fence) { f.Spec.CellLost = true })
		Expect(err).To(invalid)

		By("a deletion, which raises the number too")
		_, err = update(func(f *runtimev1alpha1.Fence) { controllerutil.AddFinalizer(f, "test.ectobase.dev/hold") })
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_, err := update(func(f *runtimev1alpha1.Fence) { controllerutil.RemoveFinalizer(f, "test.ectobase.dev/hold") })
			Expect(err).NotTo(HaveOccurred())
		})
		Expect(k8sClient.Delete(ctx, fence)).To(Succeed())
		Expect(complete("later")).To(Succeed(), "a status write on a Complete Fence judges the entries no more")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fence), f)).To(Succeed())
		Expect(f.Generation).To(Equal(int64(3)))
		Expect(meta.FindStatusCondition(f.Status.Conditions, runtimev1alpha1.ConditionComplete)).To(HaveField("Message", "later"))
	})

	It("refuses a Fence not named after the epoch it fences", func() {
		other := fence.DeepCopy()
		other.ObjectMeta = metav1.ObjectMeta{Namespace: ns.Name, Name: runtimev1alpha1.FenceName(fence.Spec.MachineRef, 2)}
		err := k8sClient.Create(ctx, other)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
	})
})
