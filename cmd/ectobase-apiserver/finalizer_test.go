// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Finalizers are put on by server-side apply and dropped by
// applyutil.DropFinalizer, a JSON patch that removes only the one entry. An
// apply that drops its manager's last finalizer, when no other manager owns
// one, removes the whole list, the entries nobody owns with it: the
// foregroundDeletion and orphan finalizers the apiserver adds on delete.
var _ = Describe("dropping a finalizer", func() {
	ctx := envtest.Context()
	const (
		holder     = "test-finalizer-holder"
		other      = "test-finalizer-other"
		ours       = "compute.ectobase.dev/test-hold"
		theirs     = "compute.ectobase.dev/test-other-hold"
		foreground = metav1.FinalizerDeleteDependents
		orphan     = metav1.FinalizerOrphanDependents
	)

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "finalizer-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	get := func(name string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: name}, m)).To(Succeed())
		return m
	}
	// release clears whatever finalizers a spec left, so the Machine goes:
	// no garbage collector runs here to remove foregroundDeletion or orphan.
	release := func(name string) {
		m := &computev1alpha1.Machine{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: name}, m); apierrors.IsNotFound(err) {
			return
		}
		patch := client.MergeFrom(m.DeepCopy())
		m.Finalizers = nil
		Expect(client.IgnoreNotFound(k8sClient.Patch(ctx, m, patch))).To(Succeed())
	}
	hold := func(m *computev1alpha1.Machine, manager, finalizer string) {
		Expect(k8sClient.Apply(ctx, computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithFinalizers(finalizer),
			client.FieldOwner(manager), client.ForceOwnership)).To(Succeed())
	}
	create := func(name string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}}
		m.Spec.Power = computev1alpha1.PowerOn
		m.Spec.MachineClassRef = computev1alpha1.LocalObjectReference{Name: "small"}
		m.Spec.Volumes = []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: "root"}}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(release, name)
		hold(m, holder, ours)
		return get(name)
	}
	owns := func(m *computev1alpha1.Machine, manager, finalizer string) bool {
		for _, e := range m.ManagedFields {
			if e.Manager == manager && e.FieldsV1 != nil && e.Operation == metav1.ManagedFieldsOperationApply {
				if containsEntry(e.FieldsV1.GetRawString(), finalizer) {
					return true
				}
			}
		}
		return false
	}

	It("keeps foregroundDeletion on a Machine deleted in the foreground", func() {
		m := create("fg")
		Expect(k8sClient.Delete(ctx, m, client.PropagationPolicy(metav1.DeletePropagationForeground))).To(Succeed())
		m = get("fg")
		Expect(m.Finalizers).To(ConsistOf(ours, foreground))

		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, m, ours)).To(Succeed())
		Expect(get("fg").Finalizers).To(ConsistOf(foreground), "the foreground deletion still waits for the dependents")
	})

	It("keeps orphan on a Machine deleted with propagationPolicy=Orphan", func() {
		m := create("orphan")
		Expect(k8sClient.Delete(ctx, m, client.PropagationPolicy(metav1.DeletePropagationOrphan))).To(Succeed())
		m = get("orphan")
		Expect(m.Finalizers).To(ConsistOf(ours, orphan))

		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, m, ours)).To(Succeed())
		Expect(get("orphan").Finalizers).To(ConsistOf(orphan), "the dependents are still orphaned, not deleted")
	})

	It("keeps another party's finalizer, and that party's ownership of it", func() {
		m := create("shared")
		hold(m, other, theirs)
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, get("shared"), ours)).To(Succeed())
		got := get("shared")
		Expect(got.Finalizers).To(ConsistOf(theirs))
		Expect(owns(got, other, theirs)).To(BeTrue())
	})

	It("removes the entry from its manager's managed fields, and lets the manager put it on again", func() {
		m := create("reapply")
		Expect(owns(m, holder, ours)).To(BeTrue())
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, m, ours)).To(Succeed())
		got := get("reapply")
		Expect(got.Finalizers).To(BeEmpty())
		Expect(owns(got, holder, ours)).To(BeFalse(), "nobody owns an item that is gone")

		hold(got, holder, ours)
		got = get("reapply")
		Expect(got.Finalizers).To(ConsistOf(ours))
		Expect(owns(got, holder, ours)).To(BeTrue())

		By("dropping it by applying none, which the manager owns again")
		Expect(k8sClient.Apply(ctx, computeac.Machine(got.Name, got.Namespace).WithUID(got.UID),
			client.FieldOwner(holder), client.ForceOwnership)).To(Succeed())
		Expect(get("reapply").Finalizers).To(BeEmpty())
	})

	It("treats a Machine re-created under the name as gone", func() {
		stale := create("again")
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, stale.DeepCopy(), ours)).To(Succeed())
		Expect(k8sClient.Delete(ctx, stale)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(stale), &computev1alpha1.Machine{}))
		}).Should(BeTrue())

		fresh := create("again")
		Expect(fresh.UID).NotTo(Equal(stale.UID))
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, stale, ours)).To(Succeed())
		Expect(get("again").Finalizers).To(ConsistOf(ours), "the new incarnation keeps its finalizer")
	})

	It("refuses a guarded drop from a Machine changed since it was read", func() {
		m := create("guarded")
		stale := m.DeepCopy()
		m.Labels = map[string]string{"changed": "yes"}
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, stale, ours, applyutil.IfUnchanged())).To(MatchError(applyutil.ErrChanged))
		Expect(get("guarded").Finalizers).To(ConsistOf(ours))

		current := get("guarded")
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, current, ours, applyutil.IfUnchanged())).To(Succeed())
		Expect(get("guarded").Finalizers).To(BeEmpty())
	})

	// The upstream behaviour the helper exists for, kept as a probe: should
	// server-side apply stop removing unowned items, this spec says so.
	It("loses foregroundDeletion to an apply that drops the last owned finalizer", func() {
		m := create("probe")
		Expect(k8sClient.Delete(ctx, m, client.PropagationPolicy(metav1.DeletePropagationForeground))).To(Succeed())
		Expect(k8sClient.Apply(ctx, computeac.Machine(m.Name, m.Namespace).WithUID(m.UID),
			client.FieldOwner(holder), client.ForceOwnership)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}))
		}).Should(BeTrue(), "the foreground deletion ended with no garbage collector having run")
	})
})

// containsEntry reports whether a managedFields FieldsV1 document names the
// metadata.finalizers item value.
func containsEntry(fields, value string) bool {
	return strings.Contains(fields, `"v:\"`+value+`\""`)
}
