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
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/volumescheduler"
	"github.com/ectobase/ectobase/internal/testenv"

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

	// reportCapacity writes the pool's status as its volumeprovider would:
	// class standard, total and allocated bytes, and Ready or not, at the
	// pool's generation.
	reportCapacity := func(name, total, allocated string, ready bool) {
		status := metav1.ConditionTrue
		if !ready {
			status = metav1.ConditionFalse
		}
		Eventually(func(g Gomega) {
			p := &storagev1alpha1.VolumePool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: poolName(name)}, p)).To(Succeed())
			available := resource.MustParse(total)
			available.Sub(resource.MustParse(allocated))
			p.Status = storagev1alpha1.VolumePoolStatus{
				Classes: []storagev1alpha1.VolumePoolClassStatus{{Name: "standard"}},
				Capacity: storagev1alpha1.VolumePoolCapacity{
					Total:     resource.MustParse(total),
					Allocated: resource.MustParse(allocated),
					Available: available,
				},
				Conditions: []metav1.Condition{{
					Type: storagev1alpha1.ConditionReady, Status: status, Reason: storagev1alpha1.ReasonReady,
					LastTransitionTime: metav1.Now(), ObservedGeneration: p.Generation,
				}},
			}
			g.Expect(provider.Status().Update(ctx, p)).To(Succeed())
		}).Should(Succeed())
	}
	// report is reportCapacity with nothing allocated.
	report := func(name, available string, ready bool) {
		reportCapacity(name, available, "0", ready)
	}

	// newPool creates a pool labelled for this spec and reports its status.
	newPool := func(name, available string, ready bool) {
		p := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{
			Name: poolName(name), Labels: map[string]string{"test": ns.Name},
		}}
		p.Spec.IdentityRef = providerRef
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

	reconcileResult := func(name string) ctrl.Result {
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key(name)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	reconcile := func(name string) { reconcileResult(name) }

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

	// hold puts a finalizer on the Volume, removed again after the spec, so
	// that deleting it leaves it terminating.
	hold := func(name string) {
		vol := get(name)
		vol.Finalizers = append(vol.Finalizers, "test.ectobase.dev/hold")
		Expect(k8sClient.Update(ctx, vol)).To(Succeed())
		DeferCleanup(func() {
			vol := &storagev1alpha1.Volume{}
			if err := k8sClient.Get(ctx, key(name), vol); apierrors.IsNotFound(err) {
				return
			}
			vol.Finalizers = nil
			Expect(k8sClient.Update(ctx, vol)).To(Succeed())
		})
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

	It("stamps NoFit with the generation it was computed for", func() {
		newPool("a", "5Gi", true)
		vol := newVolume("data", "10Gi")
		reconcile("data")
		Expect(scheduled("data").ObservedGeneration).To(Equal(int64(1)))

		vol = get(vol.Name)
		vol.Spec.Size = resource.MustParse("20Gi")
		Expect(k8sClient.Update(ctx, vol)).To(Succeed())
		reconcile("data")
		c := scheduled("data")
		Expect(c.Reason).To(Equal(storagev1alpha1.ReasonNoFit))
		Expect(c.ObservedGeneration).To(Equal(int64(2)), "the same NoFit, for the new generation")
	})

	It("skips a pool that is not Ready", func() {
		newPool("a", "100Gi", false)
		newVolume("data", "10Gi")

		reconcile("data")
		Expect(poolOf("data")).To(BeEmpty())
		Expect(scheduled("data").Message).To(ContainSubstring("1 not Ready"))
	})

	// reportCapabilities sets the capabilities in the pool's status, as its
	// volumeprovider reports them, keeping the rest of the status.
	reportCapabilities := func(name string, capabilities ...string) {
		Eventually(func(g Gomega) {
			p := &storagev1alpha1.VolumePool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: poolName(name)}, p)).To(Succeed())
			p.Status.Capabilities = capabilities
			g.Expect(provider.Status().Update(ctx, p)).To(Succeed())
		}).Should(Succeed())
	}
	// newSourcedVolume is newVolume, imported from an OCI disk artifact.
	newSourcedVolume := func(name, size string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef:     storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:               resource.MustParse(size),
				VolumePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				Source: &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{
					Reference: "registry.example.com/disks/ubuntu:24.04",
				}},
			},
		}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		return vol
	}

	It("places a sourced Volume only on a pool that imports OCI disks, even when another packs tighter", func() {
		newPool("plain", "20Gi", true)
		newPool("importing", "100Gi", true)
		reportCapabilities("importing", storagev1alpha1.VolumePoolCapabilityOCIDisk)
		newSourcedVolume("data", "10Gi")

		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("importing")))
	})

	It("waits with NoFit, naming the missing capability, while no pool imports OCI disks", func() {
		newPool("plain", "100Gi", true)
		newSourcedVolume("data", "10Gi")

		reconcile("data")
		Expect(poolOf("data")).To(BeEmpty())
		c := scheduled("data")
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal(storagev1alpha1.ReasonNoFit))
		Expect(c.Message).To(ContainSubstring("1 lack a capability the volume needs"))
	})

	It("does not place a Volume that is being deleted", func() {
		newPool("a", "100Gi", true)
		vol := newVolume("data", "10Gi")
		hold("data")
		Expect(k8sClient.Delete(ctx, vol)).To(Succeed())

		reconcile("data")
		Expect(poolOf("data")).To(BeEmpty())
		Expect(get("data").Labels).NotTo(HaveKey(storagev1alpha1.LabelVolumePool))
		applies, statusApplies := reader.Writes()
		Expect(applies + statusApplies).To(BeZero())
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

	It("drops an assumption once the cache shows the placement and the pool has absorbed it", func() {
		newPool("a", "10Gi", true)
		first := newVolume("first", "8Gi")
		reader.Freeze(first)
		reconcile("first")
		Expect(poolOf("first")).To(Equal(poolName("a")))

		By("letting the cache catch up and the pool account for the first")
		reader.Thaw()
		reportCapacity("a", "10Gi", "8Gi", true)
		newVolume("second", "2Gi")
		reconcile("second")
		Expect(poolOf("second")).To(Equal(poolName("a")), "the first counts once, not as placed and assumed")
	})

	It("keeps a Volume on the pool it assumed while the cache shows it unplaced", func() {
		newPool("a", "10Gi", true)
		newPool("b", "100Gi", true)
		first := newVolume("first", "8Gi")
		reader.Freeze(first)
		reconcile("first")
		Expect(poolOf("first")).To(Equal(poolName("a")))

		By("reconciling it again before the cache has caught up")
		reconcile("first")
		Expect(poolOf("first")).To(Equal(poolName("a")), "its own assumption must not push it to another pool")
		Expect(get("first").Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, poolName("a")))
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
		applies, statusApplies := reader.Writes()
		Expect(applies).To(Equal(1), "the pool label")
		Expect(statusApplies).To(Equal(1), "the placement")

		reconcile("data")
		applies, statusApplies = reader.Writes()
		Expect(applies).To(BeZero())
		Expect(statusApplies).To(BeZero())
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
		res := reconcileResult("data")
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the conflict of the stale write is retried")
		Expect(poolOf("data")).To(Equal(poolName("a")), "a status apply that omits volumePoolRef must not remove it")
		Expect(scheduled("data").Status).To(Equal(metav1.ConditionTrue))
	})

	It("keeps a placement sticky across a new reconciler with a stale cache", func() {
		newPool("a", "10Gi", true)
		vol := newVolume("data", "8Gi")
		reader.Freeze(vol)
		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("a")))

		By("reconciling with a scheduler that has no assumption, a stale cache, and only pool b fitting")
		report("a", "2Gi", true)
		newPool("b", "100Gi", true)
		r = &volumescheduler.Reconciler{Client: reader}
		res := reconcileResult("data")
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the conflict of the stale bind is retried")
		Expect(poolOf("data")).To(Equal(poolName("a")), "placement is sticky")
		Expect(get("data").Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, poolName("a")))

		By("reconciling once the cache has caught up")
		reader.Thaw()
		reconcile("data")
		Expect(poolOf("data")).To(Equal(poolName("a")))
		Expect(get("data").Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, poolName("a")))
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

	It("does not place a Volume re-created under the name of the one the cache shows", func() {
		newPool("a", "20Gi", true)
		old := newVolume("data", "10Gi")
		By("labelling the old Volume for pool a, as a bind interrupted after its label would")
		labelled := storageac.Volume(old.Name, ns.Name).WithUID(old.UID).
			WithLabels(map[string]string{storagev1alpha1.LabelVolumePool: poolName("a")})
		Expect(k8sClient.Apply(ctx, labelled, client.FieldOwner(volumescheduler.FieldManager), client.ForceOwnership)).To(Succeed())
		reader.Freeze(get("data"))

		By("re-creating it, too large for pool a")
		Expect(k8sClient.Delete(ctx, old)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, key("data"), &storagev1alpha1.Volume{}))
		}).Should(BeTrue())
		newVolume("data", "50Gi")
		reader.Writes()

		res := reconcileResult("data")
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the Volume is looked at again once the cache shows it")
		Expect(poolOf("data")).To(BeEmpty())
		Expect(get("data").Labels).NotTo(HaveKey(storagev1alpha1.LabelVolumePool))
		_, statusApplies := reader.Writes()
		Expect(statusApplies).To(BeZero(), "the UID-guarded label apply stops the bind before the status")

		By("placing another Volume while the cache still shows the old one: nothing was assumed for it")
		newVolume("other", "15Gi")
		reconcile("other")
		Expect(poolOf("other")).To(Equal(poolName("a")))
	})

	Describe("with a running manager", func() {
		// run starts a manager running the volume scheduler on this spec's
		// namespace; it stops when the spec ends.
		run := func() {
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme:     testenv.Scheme(),
				Metrics:    metricsserver.Options{BindAddress: "0"},
				Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{ns.Name: {}}},
				Controller: config.Controller{SkipNameValidation: ptr.To(true)},
			})
			Expect(err).NotTo(HaveOccurred())
			Expect((&volumescheduler.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
			testenv.RunManager(mgr)
		}
		eventuallyPlaced := func(name, pool string) {
			Eventually(func(g Gomega) {
				vol := &storagev1alpha1.Volume{}
				g.Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
				g.Expect(vol.Status.VolumePoolRef).NotTo(BeNil())
				g.Expect(vol.Status.VolumePoolRef.Name).To(Equal(poolName(pool)))
			}).Should(Succeed())
		}
		eventuallyNoFit := func(name string) {
			Eventually(func(g Gomega) {
				vol := &storagev1alpha1.Volume{}
				g.Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
				c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionScheduled)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonNoFit))
			}).Should(Succeed())
		}
		// waitBehind places an 8Gi Volume "big" on pool a (10Gi, which has
		// not accounted for it), then a 5Gi Volume "waiting" that no longer fits.
		waitBehind := func() *storagev1alpha1.Volume {
			newPool("a", "10Gi", true)
			big := newVolume("big", "8Gi")
			eventuallyPlaced("big", "a")
			newVolume("waiting", "5Gi")
			eventuallyNoFit("waiting")
			return big
		}

		BeforeEach(run)

		It("retries a Volume in NoFit when a pool reports room", func() {
			newPool("a", "5Gi", true)
			newVolume("data", "10Gi")
			eventuallyNoFit("data")

			report("a", "50Gi", true)
			eventuallyPlaced("data", "a")
		})

		It("retries a Volume in NoFit when a placed Volume is deleted", func() {
			big := waitBehind()
			Expect(k8sClient.Delete(ctx, big)).To(Succeed())
			eventuallyPlaced("waiting", "a")
		})

		It("retries a Volume in NoFit when a placed Volume fails", func() {
			waitBehind()
			failed := storageac.Volume("big", ns.Name).WithStatus(storageac.VolumeStatus().
				WithPhase(storagev1alpha1.VolumePhaseFailed))
			Expect(k8sClient.Status().Apply(ctx, failed, client.FieldOwner("test-volumeprovider"), client.ForceOwnership)).To(Succeed())
			eventuallyPlaced("waiting", "a")
		})
	})
})
