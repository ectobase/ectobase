// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumescheduler_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/volumescheduler"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("volume scheduler", func() {
	ctx := context.Background()
	var (
		ns     *corev1.Namespace
		reader *staleClient
		r      *volumescheduler.Reconciler
	)

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	// poolName scopes cluster-scoped pools to this spec's namespace.
	poolName := func(name string) string { return ns.Name + "-" + name }

	// report writes the pool's status as its volumepoollet would: class
	// standard, available bytes (nothing allocated), and Ready.
	report := func(name, available string, ready bool) {
		status := metav1.ConditionTrue
		if !ready {
			status = metav1.ConditionFalse
		}
		Eventually(func(g Gomega) {
			p := &storagev1alpha1.VolumePool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: poolName(name)}, p)).To(Succeed())
			p.Status = storagev1alpha1.VolumePoolStatus{
				Classes: []storagev1alpha1.VolumePoolClassStatus{{Name: "standard"}},
				Capacity: storagev1alpha1.VolumePoolCapacity{
					Total:     resource.MustParse(available),
					Allocated: resource.MustParse("0"),
					Available: resource.MustParse(available),
				},
				Conditions: []metav1.Condition{{
					Type: storagev1alpha1.ConditionReady, Status: status, Reason: storagev1alpha1.ReasonReady,
					LastTransitionTime: metav1.Now(), ObservedGeneration: p.Generation,
				}},
			}
			g.Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
		}).Should(Succeed())
	}

	// newPool creates a pool labelled for this spec and reports its status.
	newPool := func(name, available string, ready bool) {
		p := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{
			Name: poolName(name), Labels: map[string]string{"test": ns.Name},
		}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, p)
		report(name, available, ready)
	}

	// newVolume creates a Volume of class standard restricted to this spec's pools.
	newVolume := func(name, size string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef:     storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:               resource.MustParse(size),
				VolumePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
			},
		}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		return vol
	}

	reconcile := func(name string) {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key(name)})
		Expect(err).NotTo(HaveOccurred())
	}

	get := func(name string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
		return vol
	}

	poolOf := func(name string) string {
		if ref := get(name).Status.VolumePoolRef; ref != nil {
			return ref.Name
		}
		return ""
	}

	scheduled := func(name string) *metav1.Condition {
		return meta.FindStatusCondition(get(name).Status.Conditions, storagev1alpha1.ConditionScheduled)
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "volumescheduler-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		reader = newStaleClient(k8sClient)
		r = &volumescheduler.Reconciler{Client: reader}
	})

	It("binds a Volume to a Ready pool that fits, with its label and Scheduled=True", func() {
		newPool("a", "100Gi", true)
		newVolume("data", "10Gi")

		reconcile("data")
		vol := get("data")
		Expect(poolOf("data")).To(Equal(poolName("a")))
		Expect(vol.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, poolName("a")))
		c := scheduled("data")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(storagev1alpha1.ReasonScheduled))
		Expect(c.ObservedGeneration).To(Equal(vol.Generation))
	})

	It("chooses the fullest pool that still fits", func() {
		newPool("roomy", "100Gi", true)
		newPool("snug", "20Gi", true)
		newPool("small", "5Gi", true)
		newVolume("data", "10Gi")

		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("snug")))
	})

	It("waits with NoFit and binds once a pool reports room", func() {
		newPool("a", "5Gi", true)
		newVolume("data", "10Gi")

		reconcile("data")
		Expect(poolOf("data")).To(BeEmpty())
		c := scheduled("data")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(storagev1alpha1.ReasonNoFit))
		Expect(c.Message).To(ContainSubstring("1 without room"))

		report("a", "50Gi", true)
		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("a")))
		Expect(scheduled("data").Status).To(Equal(metav1.ConditionTrue))
	})

	It("skips a pool that is not Ready", func() {
		newPool("a", "100Gi", false)
		newVolume("data", "10Gi")

		reconcile("data")
		Expect(poolOf("data")).To(BeEmpty())
		Expect(scheduled("data").Message).To(ContainSubstring("1 not Ready"))
	})

	It("does not double-book a pool while the cache has not seen a placement", func() {
		newPool("a", "10Gi", true)
		first, second := newVolume("first", "8Gi"), newVolume("second", "8Gi")
		reader.Freeze(first)
		reader.Freeze(second)

		reconcile("first")
		Expect(poolOf("first")).To(Equal(poolName("a")))

		By("placing the second while the cache shows the first unplaced")
		reconcile("second")
		Expect(poolOf("second")).To(BeEmpty(), "the assumed placement of the first counts")
		Expect(scheduled("second").Reason).To(Equal(storagev1alpha1.ReasonNoFit))

		By("placing it again once the cache has caught up, the pool still not accounting for the first")
		reader.Thaw()
		reconcile("second")
		Expect(poolOf("second")).To(BeEmpty())
	})

	It("keeps a placement sticky and restores a lost pool label", func() {
		newPool("a", "100Gi", true)
		newVolume("data", "10Gi")
		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("a")))

		By("adding a fuller pool that fits, and dropping the pool label")
		newPool("b", "20Gi", true)
		vol := get("data")
		unlabelled := vol.DeepCopy()
		delete(unlabelled.Labels, storagev1alpha1.LabelVolumePool)
		Expect(k8sClient.Patch(ctx, unlabelled, client.MergeFrom(vol))).To(Succeed())

		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("a")))
		Expect(get("data").Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, poolName("a")))
	})

	It("writes nothing for a placed Volume that shows its placement", func() {
		newPool("a", "100Gi", true)
		newVolume("data", "10Gi")
		reconcile("data")
		settled := get("data").ResourceVersion

		reconcile("data")
		Expect(get("data").ResourceVersion).To(Equal(settled))
	})

	It("does not unplace a Volume whose placement neither the cache nor an assumption shows", func() {
		newPool("a", "10Gi", true)
		vol := newVolume("data", "8Gi")
		reader.Freeze(vol)
		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("a")))

		By("reconciling with a scheduler that has no assumption, a stale cache and a pool reporting the volume")
		report("a", "2Gi", true)
		r = &volumescheduler.Reconciler{Client: reader}
		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("a")), "a status apply that omits volumePoolRef must not remove it")
		Expect(scheduled("data").Status).To(Equal(metav1.ConditionTrue))
	})

	It("does not recreate a Volume deleted while the cache still shows it", func() {
		newPool("a", "100Gi", true)
		vol := newVolume("data", "10Gi")
		reader.Freeze(vol)
		Expect(k8sClient.Delete(ctx, vol)).To(Succeed())

		reconcile("data")
		err := k8sClient.Get(ctx, key("data"), &storagev1alpha1.Volume{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
	})
})
