// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("pool reporter", func() {
	pool := func(b *backend) *storagev1alpha1.VolumePool {
		return &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: b.pool}}
	}

	It("registers its VolumePool Ready with its labels, classes, capacity and reachability", func() {
		b := newBackend()
		other := &storagev1alpha1.VolumeClass{
			ObjectMeta: metav1.ObjectMeta{Name: b.class + "-other"},
			Spec:       storagev1alpha1.VolumeClassSpec{Provisioner: "someone-else.storage.ectobase.dev"},
		}
		Expect(central.Create(ctx, other)).To(Succeed())
		DeferCleanup(central.Delete, ctx, other)
		b.start()

		vp := pool(b)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vp).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(vp.Labels).To(HaveKeyWithValue("zone", "a"))
			g.Expect(vp.Status.Classes).To(Equal([]storagev1alpha1.VolumePoolClassStatus{{Name: b.class}}))
			g.Expect(vp.Status.Capacity.Total.String()).To(Equal("100Gi"))
			g.Expect(vp.Status.Capacity.Allocated.IsZero()).To(BeTrue())
			g.Expect(vp.Status.Capacity.Available.String()).To(Equal("100Gi"))
			g.Expect(vp.Status.ReachableFrom).NotTo(BeNil())
			g.Expect(vp.Status.ReachableFrom.MatchLabels).To(Equal(map[string]string{"zone": "a"}))
		}).Should(Succeed())

		By("listing a class added later, and dropping it once it is deleted")
		b.newClass(b.class+"-late", true)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vp), vp)).To(Succeed())
			g.Expect(vp.Status.Classes).To(ConsistOf(
				storagev1alpha1.VolumePoolClassStatus{Name: b.class}, storagev1alpha1.VolumePoolClassStatus{Name: b.class + "-late"}))
		}).Should(Succeed())
		Expect(central.Delete(ctx, &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: b.class + "-late"}})).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vp), vp)).To(Succeed())
			g.Expect(vp.Status.Classes).To(Equal([]storagev1alpha1.VolumePoolClassStatus{{Name: b.class}}))
		}).Should(Succeed())
	})

	It("reports the capabilities its VolumeRuntime advertises, and follows a change", func() {
		b := newBackend()
		b.start()
		vp := pool(b)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vp).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(vp.Status.Capabilities).To(Equal([]string{storagev1alpha1.VolumePoolCapabilityOCIDisk, storagev1alpha1.VolumePoolCapabilityDelegation}))
		}).Should(Succeed())

		b.volumes.SetCapability(volumeprovider.CapabilityVolumeSources, "")
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vp).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(vp.Status.Capabilities).To(Equal([]string{storagev1alpha1.VolumePoolCapabilityDelegation}))
		}).Should(Succeed())
	})

	It("publishes writer-handoff only while its VolumeRuntime advertises it, and withdraws it when the key goes, but not when a check fails (§4.24)", func() {
		b := newBackend(func(f *fake.VolumeRuntime) { f.Capabilities[volumeprovider.CapabilityVolumeWriterHandoff] = "true" })
		b.start()
		vp := pool(b)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vp).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(vp.Status.Capabilities).To(ConsistOf(storagev1alpha1.VolumePoolCapabilityOCIDisk, storagev1alpha1.VolumePoolCapabilityWriterHandoff, storagev1alpha1.VolumePoolCapabilityDelegation))
		}).Should(Succeed())

		By("the key going away")
		b.volumes.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "")
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vp).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(vp.Status.Capabilities).To(Equal([]string{storagev1alpha1.VolumePoolCapabilityOCIDisk, storagev1alpha1.VolumePoolCapabilityDelegation}))
		}).Should(Succeed())

		By("advertised again, then a check that fails")
		b.volumes.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "true")
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vp).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(vp.Status.Capabilities).To(ContainElement(storagev1alpha1.VolumePoolCapabilityWriterHandoff))
		}).Should(Succeed())
		b.volumes.SetCapability(volumeprovider.CapabilityVolumeDrivers, "")
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vp).Status).To(Equal(metav1.ConditionFalse))
			g.Expect(vp.Status.Capabilities).To(ContainElement(storagev1alpha1.VolumePoolCapabilityWriterHandoff))
		}).Should(Succeed())
	})

	It("accounts for the Volumes placed on it that have not failed", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()

		newVolume(ns, "counted", b.class, "10Gi", b.pool)
		newVolume(ns, "elsewhere", b.class, "7Gi", "some-other-pool")
		failed := newVolume(ns, "failed", b.class, "5Gi", b.pool)
		By("marking one Volume Failed and held, as the volumeprovider would after an Invalid create")
		held := storageac.Volume(failed.Name, ns).WithUID(failed.UID).WithStatus(storageac.VolumeStatus().
			WithPhase(storagev1alpha1.VolumePhaseFailed).
			WithConditions(metav1ac.Condition().
				WithType(storagev1alpha1.ConditionReady).WithStatus(metav1.ConditionFalse).
				WithReason(storagev1alpha1.ReasonInvalid).WithMessage("rejected").
				WithObservedGeneration(failed.Generation).WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, held, client.FieldOwner("test-volumeprovider"), client.ForceOwnership)).To(Succeed())

		vp := pool(b)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vp), vp)).To(Succeed())
			g.Expect(vp.Status.Capacity.Allocated.Cmp(resource.MustParse("10Gi"))).To(BeZero())
			g.Expect(vp.Status.Capacity.Available.Cmp(resource.MustParse("90Gi"))).To(BeZero())
		}).Should(Succeed())
	})

	It("reports its VolumePool not Ready while the VolumeRuntime fails its check", func() {
		b := newBackend(func(f *fake.VolumeRuntime) { f.Capabilities = nil })
		b.start()

		Eventually(func(g Gomega) {
			c := readyOf(g, pool(b))
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonEndpointsUnavailable))
			g.Expect(c.Message).To(ContainSubstring(volumeprovider.CapabilityVolumeDrivers))
		}).Should(Succeed())
	})
})
