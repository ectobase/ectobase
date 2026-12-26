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

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	delegate  = volumeruntimev1alpha1.VolumeRuntime_Delegate_FullMethodName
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
		Expect(b.calls.count(delegate)).To(BeZero())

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
		By("a grant below a range that has ended, one Constrained, and one whose Volume the backend has not created")
		over := newVolume(ns, "over", b.class, "10Gi", b.pool)
		ended := newGrant(over, "ended.e5.root", 5, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, ended).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		Expect(central.Delete(ctx, ended)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(central.Get(ctx, client.ObjectKeyFromObject(ended), ended))
		}).Should(BeTrue())
		held := newGrant(over, "held.e3.root", 3, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, held).Reason).To(Equal(runtimev1alpha1.ReasonDelegationEnded)) }).Should(Succeed())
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
		Expect(va.Finalizers).To(BeEmpty(), "nothing is delegated before the grant is placed")
		Expect(b.calls.count(delegate)).To(BeZero())
	})

	It("delegates a placed grant to its cell", func() {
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
		d := b.volumes.Delegation(string(vol.UID))
		Expect(d.BaseAttachmentID).To(Equal(string(va.UID)), "the attachment_id is the VolumeAttachment's UID")
		Expect(d.AssignmentUID).To(Equal(string(va.Spec.InstanceUID)))
		Expect(d.CellUID).To(Equal(string(testenv.TestCell().UID)))
		Expect([]int64{d.BaseEpoch, d.UpToEpoch}).To(Equal([]int64{3, 3 + runtimev1alpha1.DelegatedEpochs}))
		Expect(b.volumes.AttachmentIDs()).To(BeEmpty(), "central publishes nothing")
	})

	It("ends a deleted grant's delegation before it lets it go", func() {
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
		Expect(b.volumes.Delegation(string(vol.UID)).Ended).To(BeTrue())
	})

	It("ends a deleted grant's delegation only once no other finalizer holds it", func() {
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
			g.Expect(b.volumes.Delegation(string(vol.UID)).Ended).To(BeFalse())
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
		Expect(b.volumes.Delegation(string(vol.UID)).Ended).To(BeTrue())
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
		before := b.calls.count(delegate)
		Consistently(expectLost).WithTimeout(3 * time.Second).Should(Succeed())
		// The resync interval is 1s: a few retries, not a backoff's dozens.
		Expect(b.calls.count(delegate) - before).To(BeNumerically("<=", 6))

		By("restoring the volume on the backend")
		_, err = b.raw.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: string(vol.UID), SizeBytes: vol.Spec.Size.Value()})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(readyOf(g, vol).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("lets a Volume go once its last grant is released", func() {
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
})
