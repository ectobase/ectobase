// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	publish   = volumeruntimev1alpha1.VolumeRuntime_Publish_FullMethodName
	unpublish = volumeruntimev1alpha1.VolumeRuntime_Unpublish_FullMethodName
)

// availableVolume creates a 10Gi Volume of b placed on b's pool, and waits
// until it is Available.
func availableVolume(b *backend, ns string) *storagev1alpha1.Volume {
	GinkgoHelper()
	vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
	Eventually(func(g Gomega) {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
	}).Should(Succeed())
	return vol
}

var _ = Describe("grant reconciler", func() {
	It("leaves a grant Pending while its Volume is not Available", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(createVolume, status.Error(codes.Unavailable, "backend busy"))
		b.start()
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		va := newGrant(vol, "web.e1.root", 1, true)

		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(BeEmpty())
			g.Expect(va.Finalizers).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(b.calls.count(publish)).To(BeZero())

		By("letting the backend create the Volume")
		b.calls.failWith(createVolume, nil)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
	})

	It("says on a grant that is not Ready yet that its endpoint is not ready, and touches no other", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)
		ready := newGrant(vol, "ready.e1.root", 5, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, ready).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		By("a grant refused for its epoch, one Constrained, and one whose Volume the backend has not created")
		held := newGrant(vol, "held.e1.root", 3, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, held).Reason).To(Equal(runtimev1alpha1.ReasonSuperseded)) }).Should(Succeed())
		Expect(held.Status.Phase).NotTo(Equal(runtimev1alpha1.GrantPhaseReady))
		constrained := newGrant(vol, "constrained.e1.root", 6, false)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, constrained).Reason).To(Equal(runtimev1alpha1.ReasonPending))
			g.Expect(constrained.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseConstrained))
		}).Should(Succeed())
		b.calls.failWith(createVolume, status.Error(codes.Unavailable, "backend busy"))
		waiting := newGrant(newVolume(ns, "slow", b.class, "10Gi", b.pool), "waiting.e1.root", 1, true)
		beforeReady, beforeHeld, beforeConstrained := ready.DeepCopy(), held.DeepCopy(), constrained.DeepCopy()

		By("the endpoint runs, but is not ready")
		b.volumes.SetUnready(true)
		for _, va := range []*runtimev1alpha1.VolumeAttachment{constrained, waiting} {
			Eventually(func(g Gomega) {
				c := readyOf(g, va)
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonProviderUnavailable))
				g.Expect(c.Message).To(ContainSubstring("VolumePool " + b.pool))
			}).Should(Succeed())
		}
		Expect(waiting.Status.Phase).To(BeEmpty())
		constrained.Status.Conditions, beforeConstrained.Status.Conditions = nil, nil
		Expect(constrained.Status).To(Equal(beforeConstrained.Status), "it only says so")
		said := waiting.ResourceVersion
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(ready), ready)).To(Succeed())
			g.Expect(ready).To(Equal(beforeReady), "a Ready grant is not touched")
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(held), held)).To(Succeed())
			g.Expect(held).To(Equal(beforeHeld), "a held grant is not touched")
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(waiting), waiting)).To(Succeed())
			g.Expect(waiting.ResourceVersion).To(Equal(said), "it says so once")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the endpoint ready again, while the backend still creates no Volume")
		b.volumes.SetUnready(false)
		for _, va := range []*runtimev1alpha1.VolumeAttachment{constrained, waiting} {
			Eventually(func(g Gomega) { g.Expect(readyOf(g, va).Reason).To(Equal(runtimev1alpha1.ReasonPending)) }).Should(Succeed())
		}
		b.calls.failWith(createVolume, nil)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, waiting).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
	})

	It("constrains an unplaced grant to where its pool is reachable from", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)
		va := newGrant(vol, "web.e1.root", 1, false)

		Eventually(func(g Gomega) {
			c := readyOf(g, va)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPending))
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseConstrained))
			g.Expect(va.Status.AllowedTopology).To(Equal([]metav1.LabelSelector{{MatchLabels: map[string]string{"zone": "a"}}}))
		}).Should(Succeed())
		Expect(va.Finalizers).To(BeEmpty(), "nothing is published before the grant is placed")
		Expect(b.calls.count(publish)).To(BeZero())
	})

	It("publishes a placed grant and writes its connection", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)
		va := newGrant(vol, "web.e1.root", 3, true)

		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
		Expect(va.Finalizers).To(ContainElement(storagev1alpha1.FinalizerVolumeProvider))
		conn, err := computelet.VolumeConnection(va)
		Expect(err).NotTo(HaveOccurred(), "the computelet decodes the context")
		Expect(conn.GetDriver()).To(Equal("fake"))
		Expect(conn.GetHandle()).To(Equal(string(vol.UID)), "volume_id is the Volume's UID")
		Expect(conn.GetCredential()).To(BeEmpty(), "a publication issues none")
		Expect(b.volumes.AttachmentIDs()).To(Equal([]string{string(va.UID)}), "attachment_id is the VolumeAttachment's UID")
	})

	It("unpublishes a deleted grant before it lets it go", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)
		va := newGrant(vol, "web.e1.root", 1, true)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())

		Expect(central.Delete(ctx, va)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(va), &runtimev1alpha1.VolumeAttachment{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(b.calls.count(unpublish)).To(BeNumerically(">=", 1))
		Expect(b.volumes.AttachmentIDs()).To(BeEmpty())
	})

	It("unpublishes a deleted grant only once no other finalizer holds it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)
		va := newGrant(vol, "web.e1.root", 1, true)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())

		By("holding the grant with the broker's finalizer, as a broker does while its pool copy exists")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			va.Finalizers = append(va.Finalizers, runtimev1alpha1.FinalizerBroker)
			g.Expect(central.Update(ctx, va)).To(Succeed())
		}).Should(Succeed())

		Expect(central.Delete(ctx, va)).To(Succeed())
		unpublished := b.calls.count(unpublish)
		Consistently(func(g Gomega) {
			g.Expect(b.calls.count(unpublish)).To(Equal(unpublished), "no ERI call while the broker holds the grant")
			g.Expect(b.volumes.AttachmentIDs()).To(ConsistOf(string(va.UID)))
			held := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), held)).To(Succeed())
			g.Expect(held.Finalizers).To(ContainElement(storagev1alpha1.FinalizerVolumeProvider))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the broker letting go of the grant")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			va.Finalizers = slices.DeleteFunc(va.Finalizers, func(f string) bool { return f == runtimev1alpha1.FinalizerBroker })
			g.Expect(central.Update(ctx, va)).To(Succeed())
		}).Should(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(va), &runtimev1alpha1.VolumeAttachment{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(b.calls.count(unpublish)).To(BeNumerically(">", unpublished))
		Expect(b.volumes.AttachmentIDs()).To(BeEmpty())
	})

	It("marks a grant Superseded on a stale epoch, publishes it no more, and still unpublishes it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)

		By("letting a newer holder publish the Volume at epoch 9, outside the volumeprovider")
		_, err := b.raw.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{
			AttachmentId: "newer", VolumeId: string(vol.UID), Epoch: 9, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		})
		Expect(err).NotTo(HaveOccurred())

		va := newGrant(vol, "web.e1.root", 1, true)
		Eventually(func(g Gomega) {
			c := readyOf(g, va)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonSuperseded))
		}).Should(Succeed())

		By("waiting for reconciles of events from before the Superseded write to settle")
		var publishes int
		Eventually(func() bool {
			before := b.calls.count(publish)
			time.Sleep(time.Second)
			publishes = b.calls.count(publish)
			return publishes == before
		}).Should(BeTrue())

		By("touching the grant, which publishes nothing")
		touched := va.DeepCopy()
		touched.Annotations = map[string]string{"test/touch": "1"}
		Expect(central.Patch(ctx, touched, client.MergeFrom(va))).To(Succeed())
		Consistently(b.calls.count).WithArguments(publish).WithTimeout(3 * time.Second).Should(Equal(publishes))

		By("deleting it, which unpublishes it all the same")
		Expect(central.Delete(ctx, va)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(va), &runtimev1alpha1.VolumeAttachment{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(b.calls.count(unpublish)).To(BeNumerically(">=", 1))
	})

	It("reports a grant whose Volume the backend lost on the grant and the Volume, and recovers", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)

		By("losing the volume on the backend, then placing a grant of it")
		_, err := b.raw.DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: string(vol.UID)})
		Expect(err).NotTo(HaveOccurred())
		va := newGrant(vol, "web.e1.root", 1, true)
		expectLost := func(g Gomega) {
			c := readyOf(g, va)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(volumeprovider.ReasonVolumeLost))
			c = readyOf(g, vol)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(volumeprovider.ReasonVolumeLost))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
		}
		Eventually(expectLost).Should(Succeed())
		before := b.calls.count(publish)
		Consistently(expectLost).WithTimeout(3 * time.Second).Should(Succeed())
		// The resync interval is 1s: a few retries, not a backoff's dozens.
		Expect(b.calls.count(publish) - before).To(BeNumerically("<=", 6))

		By("restoring the volume on the backend")
		_, err = b.raw.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: string(vol.UID), SizeBytes: vol.Spec.Size.Value()})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(readyOf(g, vol).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("keeps the phase and context of a grant superseded on a stale cache", func() {
		b := newBackend()
		ns := newNamespace()
		By("making an Available Volume by hand: no volumeprovider runs, the specs drive its reconcilers")
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		_, err := b.raw.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: string(vol.UID), SizeBytes: vol.Spec.Size.Value()})
		Expect(err).NotTo(HaveOccurred())
		Expect(central.Status().Apply(ctx, storageac.Volume(vol.Name, ns).WithStatus(storageac.VolumeStatus().
			WithPhase(storagev1alpha1.VolumePhaseAvailable)), client.FieldOwner("test-volumeprovider"), client.ForceOwnership)).To(Succeed())
		va := newGrant(vol, "web.e1.root", 1, true)
		asCreated := va.DeepCopy()
		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(va)}

		By("publishing the grant")
		current := volumeprovider.NewGrantReconciler(staleCache(), b.pool, b.calls)
		_, err = current.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(central.Get(ctx, req.NamespacedName, va)).To(Succeed())
		Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		Expect(va.Status.Context).NotTo(BeEmpty())

		By("letting a newer holder publish at epoch 9, then reconciling on a cache that shows the grant as created")
		_, err = b.raw.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{
			AttachmentId: "newer", VolumeId: string(vol.UID), Epoch: 9, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		})
		Expect(err).NotTo(HaveOccurred())
		_, err = volumeprovider.NewGrantReconciler(staleCache(asCreated), b.pool, b.calls).Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		By("reconciling once the cache caught up")
		_, err = current.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		c := readyOf(Default, va)
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonSuperseded))
		Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady), "a status write from the stale cache would regress the phase")
		conn, err := computelet.VolumeConnection(va)
		Expect(err).NotTo(HaveOccurred(), "a status write from the stale cache would drop the context")
		Expect(conn.GetDriver()).To(Equal("fake"))
	})

	It("lets a Volume go once its last grant is unpublished", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := availableVolume(b, ns)
		va := newGrant(vol, "web.e1.root", 1, true)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())

		Expect(central.Delete(ctx, vol)).To(Succeed())
		Consistently(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).
			WithTimeout(2 * time.Second).Should(Succeed())

		Expect(central.Delete(ctx, va)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(b.volumes.AttachmentIDs()).To(BeEmpty())
		Expect(b.volumes.VolumeIDs()).To(BeEmpty())
	})
})

var _ = Describe("grant reconciler's liveMigration", func() {
	// liveFacts holds that va reports liveMigration live with refusal why.
	liveFacts := func(va *runtimev1alpha1.VolumeAttachment, live bool, why runtimev1alpha1.LiveMigrationRefusal) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			g.Expect(va.Status.LiveMigration).To(Equal(live))
			g.Expect(va.Status.LiveMigrationRefusal).To(Equal(why))
		}).WithTimeout(10 * time.Second).Should(Succeed())
	}
	allowLive := func(b *backend, allow bool) {
		class := &storagev1alpha1.VolumeClass{}
		Expect(central.Get(ctx, client.ObjectKey{Name: b.class}, class)).To(Succeed())
		class.Spec.LiveMigration = allow
		Expect(central.Update(ctx, class)).To(Succeed())
	}

	It("carries a change of its Volume's class to a grant that does not resync", func() {
		b := newBackend(func(f *fake.VolumeRuntime) { f.Capabilities[volumeprovider.CapabilityVolumeWriterHandoff] = "true" })
		ns := newNamespace()
		b.start(func(o *volumeprovider.Options) { o.ResyncInterval = time.Hour })
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		va := newGrant(vol, "web.e1.root", 1, true)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
		liveFacts(va, false, runtimev1alpha1.LiveMigrationRefusalClassDisallows)

		By("letting the class hold its Volumes from two hosts")
		allowLive(b, true)
		liveFacts(va, true, "")
	})

	It("refuses live migration for a class that allows it over a provider without the writer handoff, and follows the capability (§4.24)", func() {
		b := newBackend()
		ns := newNamespace()
		b.start(func(o *volumeprovider.Options) { o.ResyncInterval = 2 * time.Second })
		allowLive(b, true)
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		va := newGrant(vol, "web.e1.root", 1, true)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
		By("the class alone: the regression, which wrote true")
		liveFacts(va, false, runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff)

		By("the provider advertising the writer handoff")
		b.volumes.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "true")
		liveFacts(va, true, "")

		By("the capability withdrawn on the Ready grant")
		b.volumes.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "")
		liveFacts(va, false, runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff)

		By("the class disallowing it, whatever the provider says")
		b.volumes.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "true")
		liveFacts(va, true, "")
		allowLive(b, false)
		liveFacts(va, false, runtimev1alpha1.LiveMigrationRefusalClassDisallows)
	})

	It("promotes a live migration's target while another volume's Promote takes long", func() {
		b := newBackend()
		b.volumes.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "true")
		ns := newNamespace()
		// No call times out during the spec.
		b.start(func(o *volumeprovider.Options) { o.CallTimeout = time.Minute })
		allowLive(b, true)
		By("the host the target is bound to, as its cell reports it for the pool")
		pool := &storagev1alpha1.VolumePool{}
		Eventually(func() error { return central.Get(ctx, client.ObjectKey{Name: b.pool}, pool) }).Should(Succeed())
		host := runtimev1alpha1.HostReference{Name: "h2", UID: "h2-" + pool.UID, Generation: "x"}
		report := &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(testenv.TestCell().UID, host.UID, runtimev1alpha1.ProviderVolumePool, pool.UID),
				Labels: map[string]string{storagev1alpha1.LabelVolumePool: b.pool, runtimev1alpha1.LabelCell: testenv.TestCell().Name}},
			Spec: runtimev1alpha1.HostProviderStatusSpec{
				HostRef:     host,
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: b.pool, UID: pool.UID},
				Addresses:   []string{"192.0.2.2"},
			},
		}
		Expect(central.Create(ctx, report)).To(Succeed())
		DeferCleanup(central.Delete, ctx, report)

		var volumes []*storagev1alpha1.Volume
		var targets []*runtimev1alpha1.VolumeAttachment
		for _, name := range []string{"root", "data"} {
			vol := newVolume(ns, name, b.class, "10Gi", b.pool)
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
				g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			}).Should(Succeed())
			source := newGrant(vol, "web.e1."+name, 1, true)
			Eventually(func(g Gomega) { g.Expect(readyOf(g, source).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
			target := newGrant(vol, "web.e2."+name, 2, true, func(va *runtimev1alpha1.VolumeAttachment) {
				va.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
			})
			Eventually(func(g Gomega) {
				g.Expect(readyOf(g, target).Reason).To(Equal(runtimev1alpha1.ReasonMigrationTarget))
				target.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, InstanceUID: target.Spec.InstanceUID, MachineEpoch: 2, HostRef: host}
				g.Expect(central.Status().Update(ctx, target)).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(target), target)).To(Succeed())
				g.Expect(target.Status.Authorization).NotTo(BeNil())
			}).Should(Succeed())
			volumes, targets = append(volumes, vol), append(targets, target)
		}
		release := b.calls.holdPromote(string(volumes[0].UID))
		DeferCleanup(release)

		By("central's commit: both targets turn Active, the slow one first")
		promoted := func(g Gomega, va *runtimev1alpha1.VolumeAttachment) bool {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			return va.Status.PromotedEpoch == 2
		}
		promotes := func() int { return b.calls.count(volumeruntimev1alpha1.VolumeRuntime_Promote_FullMethodName) }
		for i, target := range targets {
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(target), target)).To(Succeed())
				target.Spec.Mode = runtimev1alpha1.GrantModeActive
				g.Expect(central.Update(ctx, target)).To(Succeed())
			}).Should(Succeed())
			Eventually(promotes).Should(BeNumerically(">", i))
		}
		Eventually(func(g Gomega) { g.Expect(promoted(g, targets[1])).To(BeTrue()) }).Should(Succeed())
		Expect(promoted(Default, targets[0])).To(BeFalse())

		By("the slow Promote answered")
		release()
		Eventually(func(g Gomega) { g.Expect(promoted(g, targets[0])).To(BeTrue()) }).Should(Succeed())
	})
})
