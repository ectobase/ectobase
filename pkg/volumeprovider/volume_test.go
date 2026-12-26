// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	createVolume = volumeruntimev1alpha1.VolumeRuntime_CreateVolume_FullMethodName
	expandVolume = volumeruntimev1alpha1.VolumeRuntime_ExpandVolume_FullMethodName
	deleteVolume = volumeruntimev1alpha1.VolumeRuntime_DeleteVolume_FullMethodName
)

var _ = Describe("volume reconciler", func() {
	// expectAvailable waits until vol is Available at capacity, with Ready=True current.
	expectAvailable := func(vol *storagev1alpha1.Volume, capacity string) {
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vol).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			g.Expect(vol.Status.Capacity).NotTo(BeNil())
			g.Expect(vol.Status.Capacity.Cmp(resource.MustParse(capacity))).To(BeZero())
		}).Should(Succeed())
	}

	grow := func(vol *storagev1alpha1.Volume, size string) {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			vol.Spec.Size = resource.MustParse(size)
			g.Expect(central.Update(ctx, vol)).To(Succeed())
		}).Should(Succeed())
	}

	It("provisions a placed Volume and reports it Available", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)

		expectAvailable(vol, "10Gi")
		Expect(vol.Finalizers).To(ContainElement(storagev1alpha1.FinalizerVolumeProvider))
		Expect(vol.Status.Handle).To(Equal(string(vol.UID)), "the handle is the backend's volume_id: the Volume's UID")
		Expect(vol.Status.VolumePoolRef).NotTo(BeNil(), "the volume scheduler's field survives the volumeprovider's writes")
		Expect(b.volumes.VolumeIDs()).To(Equal([]string{string(vol.UID)}))
	})

	It("leaves alone a Volume labelled with its pool but placed on another", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", "elsewhere")
		relabelled := vol.DeepCopy()
		relabelled.Labels[storagev1alpha1.LabelVolumePool] = b.pool
		Expect(central.Patch(ctx, relabelled, client.MergeFrom(vol))).To(Succeed())

		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			g.Expect(vol.Finalizers).To(BeEmpty())
			g.Expect(vol.Status.Phase).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(b.calls.count(createVolume)).To(BeZero())
	})

	It("expands a grown Volume", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		expectAvailable(vol, "10Gi")

		grow(vol, "20Gi")
		expectAvailable(vol, "20Gi")
		Expect(b.calls.count(expandVolume)).To(BeNumerically(">=", 1))
	})

	It("refuses to grow a Volume whose class does not allow it, and keeps it Available", func() {
		b := newBackend()
		ns := newNamespace()
		b.newClass(b.class+"-fixed", false)
		b.start()
		vol := newVolume(ns, "data", b.class+"-fixed", "10Gi", b.pool)
		expectAvailable(vol, "10Gi")

		grow(vol, "20Gi")
		Eventually(func(g Gomega) {
			c := readyOf(g, vol)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonInvalid))
			g.Expect(c.Message).To(ContainSubstring("does not allow expansion"))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			g.Expect(vol.Status.Capacity.Cmp(resource.MustParse("10Gi"))).To(BeZero())
		}).Should(Succeed())
		Expect(b.calls.count(expandVolume)).To(BeZero())
	})

	It("grows a refused Volume once its class allows expansion", func() {
		b := newBackend()
		ns := newNamespace()
		fixed := b.class + "-fixed"
		b.newClass(fixed, false)
		b.start()
		vol := newVolume(ns, "data", fixed, "10Gi", b.pool)
		expectAvailable(vol, "10Gi")
		grow(vol, "20Gi")
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vol).Reason).To(Equal(storagev1alpha1.ReasonInvalid))
		}).Should(Succeed())

		By("letting the class allow expansion, which changes nothing on the Volume")
		Eventually(func(g Gomega) {
			class := &storagev1alpha1.VolumeClass{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: fixed}, class)).To(Succeed())
			class.Spec.AllowExpansion = true
			g.Expect(central.Update(ctx, class)).To(Succeed())
		}).Should(Succeed())
		expectAvailable(vol, "20Gi")
	})

	It("reports a Volume its backend lost when growing it, and retries slowly", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		expectAvailable(vol, "10Gi")

		By("losing the volume on the backend, then growing it")
		_, err := b.raw.DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: string(vol.UID)})
		Expect(err).NotTo(HaveOccurred())
		grow(vol, "20Gi")
		expectLost := func(g Gomega) {
			c := readyOf(g, vol)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(volumeprovider.ReasonVolumeLost))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			g.Expect(vol.Status.Capacity.Cmp(resource.MustParse("10Gi"))).To(BeZero())
		}
		Eventually(expectLost).Should(Succeed())
		before := b.calls.count(expandVolume)
		Consistently(expectLost).WithTimeout(3 * time.Second).Should(Succeed())
		// The resync interval is 1s: a few retries, not a backoff's dozens.
		Expect(b.calls.count(expandVolume) - before).To(BeNumerically("<=", 6))
	})

	It("marks a Volume its backend rejects Failed, and retries it once its spec changes", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(createVolume, status.Error(codes.InvalidArgument, "no such tier"))
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)

		Eventually(func(g Gomega) {
			c := readyOf(g, vol)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonInvalid))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseFailed))
		}).Should(Succeed())
		By("letting the backend accept it, and changing the spec, which lifts the hold")
		b.calls.failWith(createVolume, nil)
		grow(vol, "20Gi")
		expectAvailable(vol, "20Gi")
	})

	It("reports a missing class as ClassNotFound, not Invalid, and provisions once it exists", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		late := b.class + "-late"
		vol := newVolume(ns, "data", late, "10Gi", b.pool)

		Eventually(func(g Gomega) {
			c := readyOf(g, vol)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonClassNotFound))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhasePending), "a missing class is not a failure")
		}).Should(Succeed())
		Expect(b.calls.count(createVolume)).To(BeZero())

		By("creating the class")
		b.newClass(late, true)
		expectAvailable(vol, "10Gi")
	})

	It("keeps an Available Volume Ready when its class is deleted", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		expectAvailable(vol, "10Gi")

		Expect(central.Delete(ctx, &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: b.class}})).To(Succeed())
		Consistently(func(g Gomega) {
			c := readyOf(g, vol)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue), "the class matters only to create or grow the volume")
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("retries a CONFLICT at the resync interval, without flapping Ready", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(createVolume, eristatus.Conflict("volume exists with other parameters"))
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)

		expectConflict := func(g Gomega) {
			c := readyOf(g, vol)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonConflict))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseProvisioning))
		}
		Eventually(expectConflict).Should(Succeed())
		before := b.calls.count(createVolume)
		Consistently(expectConflict).WithTimeout(4 * time.Second).Should(Succeed())
		// The resync interval is 1s: about four retries, not thousands.
		Expect(b.calls.count(createVolume) - before).To(BeNumerically("<=", 8))
	})

	It("keeps a Conflict while the backend fails transiently", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(createVolume, eristatus.Conflict("volume exists with other parameters"))
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vol).Reason).To(Equal(storagev1alpha1.ReasonConflict))
		}).Should(Succeed())

		b.calls.failWith(createVolume, status.Error(codes.Unavailable, "backend busy"))
		before := b.calls.count(createVolume)
		Consistently(func(g Gomega) {
			g.Expect(readyOf(g, vol).Reason).To(Equal(storagev1alpha1.ReasonConflict))
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(b.calls.count(createVolume)).To(BeNumerically(">", before), "the transient failures were retried")
	})

	It("stops at a cached Volume that is gone or re-created, with no ERI call", func() {
		b := newBackend()
		ns := newNamespace()
		stale := newVolume(ns, "data", b.class, "10Gi", b.pool)
		key := client.ObjectKeyFromObject(stale)
		Expect(central.Get(ctx, key, stale)).To(Succeed())
		Expect(central.Delete(ctx, stale)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, key, &storagev1alpha1.Volume{}).Should(Satisfy(apierrors.IsNotFound))

		By("reconciling with a cache that still holds the deleted Volume")
		r := volumeprovider.NewVolumeReconciler(staleCache(stale), b.pool, b.calls)
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(b.calls.count(createVolume)).To(BeZero())

		By("re-creating the Volume under its name, which the cache does not show yet")
		fresh := newVolume(ns, "data", b.class, "10Gi", b.pool)
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred(), "an apply guarded by the old UID is refused as invalid: the Volume is gone")
		Expect(b.calls.count(createVolume)).To(BeZero())
		Expect(central.Get(ctx, key, fresh)).To(Succeed())
		Expect(fresh.Finalizers).To(BeEmpty())
		Expect(fresh.Status.Phase).To(BeEmpty())
	})

	It("drops only its own finalizer from a Volume deleted in the foreground", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		expectAvailable(vol, "10Gi")

		Expect(central.Delete(ctx, vol, client.PropagationPolicy(metav1.DeletePropagationForeground))).To(Succeed())
		DeferCleanup(func() {
			// No garbage collector runs here to remove foregroundDeletion.
			got := &storagev1alpha1.Volume{}
			if err := central.Get(ctx, client.ObjectKeyFromObject(vol), got); err == nil {
				patch := client.MergeFrom(got.DeepCopy())
				got.Finalizers = nil
				Expect(client.IgnoreNotFound(central.Patch(ctx, got, patch))).To(Succeed())
			}
		})
		Eventually(func(g Gomega) {
			got := &storagev1alpha1.Volume{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), got)).To(Succeed(), "the foreground deletion ended before the garbage collector ran")
			g.Expect(got.Finalizers).To(ConsistOf(metav1.FinalizerDeleteDependents))
		}).Should(Succeed())
		Expect(b.volumes.VolumeIDs()).To(BeEmpty())
	})

	It("deletes a Volume on its backend only once no Machine is its holder, and names the one that is", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		expectAvailable(vol, "10Gi")
		// Central has taken an epoch for the Machine, and not created the attachment yet.
		Expect(central.Status().Apply(ctx, storageac.Volume(vol.Name, ns).WithUID(vol.UID).WithStatus(storageac.VolumeStatus().
			WithAttachmentEpoch(1).WithHolder(storageac.VolumeHolder().WithName("web").WithUID("web-uid"))),
			client.FieldOwner("test-instance"), client.ForceOwnership)).To(Succeed())

		Expect(central.Delete(ctx, vol)).To(Succeed())
		waits := func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonInUse))
			g.Expect(c.Message).To(ContainSubstring("Machine web"))
			g.Expect(b.volumes.VolumeIDs()).To(ConsistOf(string(vol.UID)))
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(b.calls.count(deleteVolume)).To(BeZero())

		By("clearing the holder, as central does once the Machine has let the Volume go")
		Expect(central.Status().Patch(ctx, vol, client.RawPatch(types.MergePatchType, []byte(`{"status":{"holder":null}}`)))).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(b.volumes.VolumeIDs()).To(BeEmpty())
	})

	It("provisions nothing while the VolumeRuntime fails its check", func() {
		b := newBackend(func(f *fake.VolumeRuntime) { f.Capabilities = nil })
		ns := newNamespace()
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)

		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			g.Expect(vol.Finalizers).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(b.calls.count(createVolume)).To(BeZero())
	})
})
