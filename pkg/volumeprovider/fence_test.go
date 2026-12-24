// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const fenceCall = volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName

var _ = Describe("fence enforcement", func() {
	// available creates a 10Gi Volume of b placed on b's pool, and waits
	// until it is Available.
	available := func(b *backend, ns string) *storagev1alpha1.Volume {
		vol := newVolume(ns, "data", b.class, "10Gi", b.pool)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
		}).Should(Succeed())
		return vol
	}

	// newFence creates, as the lifecycle controller would, the Fence of
	// Machine web's epoch 1 with volumes and enforcers.
	newFence := func(ns string, volumes []runtimev1alpha1.FenceVolume, enforcers ...string) *runtimev1alpha1.Fence {
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e1"},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:      1,
				Reason:     runtimev1alpha1.FenceReasonHostLost,
				Volumes:    volumes,
				Enforcers:  enforcers,
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		return f
	}

	entryOf := func(g Gomega, f *runtimev1alpha1.Fence, name string) *runtimev1alpha1.FenceEnforcerStatus {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
		return runtimev1alpha1.EnforcerStatus(f, name)
	}

	It("fences its pool's volumes up to the Fence's epochs and reports Enforced; a Publish at the fenced epoch is then FENCED", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := available(b, ns)
		va := newGrant(vol, "web.e1.root", 3, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())

		mine := runtimev1alpha1.VolumePoolEnforcer(b.pool)
		f := newFence(ns, []runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, UpToEpoch: 3, Pool: b.pool}}, mine, "evpn")

		Eventually(func(g Gomega) {
			e := entryOf(g, f, mine)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
		Expect(b.calls.count(fenceCall)).To(BeNumerically(">=", 1))
		Expect(f.Status.Enforcers).To(HaveLen(1), "the volumeprovider reports its own entry only")

		_, err := b.raw.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{
			AttachmentId: "zombie", VolumeId: string(vol.UID), Epoch: 3, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "a Publish at the fenced epoch: got %v", err)
		_, err = b.raw.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{
			AttachmentId: "next", VolumeId: string(vol.UID), Epoch: 4, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		})
		Expect(err).NotTo(HaveOccurred(), "the next holder's epoch is above the fence")
		Eventually(func(g Gomega) {
			c := readyOf(g, va)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonSuperseded), "the fenced grant's next Publish is refused")
		}).Should(Succeed())
	})

	It("passes a lost host's addresses through to the backend's Fence", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := available(b, ns)
		va := newGrant(vol, "web.e1.root", 2, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())

		mine := runtimev1alpha1.VolumePoolEnforcer(b.pool)
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e1"},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef:    runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:         1,
				Reason:        runtimev1alpha1.FenceReasonHostLost,
				Volumes:       []runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, UpToEpoch: 2, Pool: b.pool}},
				Enforcers:     []string{mine},
				HostAddresses: []string{"10.0.0.1", "fd00:10::1"},
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())

		Eventually(func(g Gomega) {
			e := entryOf(g, f, mine)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
		Expect(b.volumes.FencedHostAddresses(string(vol.UID))).To(Equal([]string{"10.0.0.1", "fd00:10::1"}))
	})

	It("fences every volume of a lost host nobody knows an address of, but stays Failed until an operator vouches for the host", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		mine := runtimev1alpha1.VolumePoolEnforcer(b.pool)
		var volumes []runtimev1alpha1.FenceVolume
		for _, name := range []string{"data", "logs"} {
			vol := newVolume(ns, name, b.class, "10Gi", b.pool)
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
				g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			}).Should(Succeed())
			volumes = append(volumes, runtimev1alpha1.FenceVolume{VolumeUID: vol.UID, UpToEpoch: 2, Pool: b.pool})
		}
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e1"},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:      1,
				Reason:     runtimev1alpha1.FenceReasonManual,
				Volumes:    volumes,
				Enforcers:  []string{mine},

				HostExclusionRequired: true,
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		Eventually(func(g Gomega) {
			e := entryOf(g, f, mine)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			g.Expect(e.Message).To(And(ContainSubstring("the lost host may still write"), ContainSubstring(string(volumes[0].VolumeUID)), ContainSubstring(string(volumes[1].VolumeUID)),
				ContainSubstring("annotate this Fence "+runtimev1alpha1.AnnotationHostExclusionConfirmed+"=<your evidence>")))
		}).Should(Succeed())
		for _, v := range volumes {
			_, err := b.raw.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: "zombie", VolumeId: string(v.VolumeUID), Epoch: 2, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE})
			Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "each volume is fenced all the same: got %v", err)
		}
		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, mine).Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the operator's evidence")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: "powered off, ticket 4711"}
			g.Expect(central.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(entryOf(g, f, mine).Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
	})

	It("lets two volumeproviders enforce one Fence side by side, each reporting its own entry under its own field manager", func() {
		a, b := newBackend(), newBackend()
		ns := newNamespace()
		a.start()
		b.start()
		volA := newVolume(ns, "data-a", a.class, "10Gi", a.pool)
		volB := newVolume(ns, "data-b", b.class, "10Gi", b.pool)
		for _, vol := range []*storagev1alpha1.Volume{volA, volB} {
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
				g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			}).Should(Succeed())
		}

		enforcerA, enforcerB := runtimev1alpha1.VolumePoolEnforcer(a.pool), runtimev1alpha1.VolumePoolEnforcer(b.pool)
		f := newFence(ns, []runtimev1alpha1.FenceVolume{
			{VolumeUID: volA.UID, UpToEpoch: 2, Pool: a.pool},
			{VolumeUID: volB.UID, UpToEpoch: 5, Pool: b.pool},
		}, enforcerA, enforcerB)

		// Both volumeproviders share the field manager ectobase-volumeprovider:
		// an entry applied under it would be removed by the other pool's
		// apply, which leaves it out, and the two would take turns.
		bothEnforced := func(g Gomega) {
			for _, name := range []string{enforcerA, enforcerB} {
				e := entryOf(g, f, name)
				g.Expect(e).NotTo(BeNil(), "the entry of %s", name)
				g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
			}
			g.Expect(f.Status.Enforcers).To(HaveLen(2))
		}
		Eventually(bothEnforced).Should(Succeed())
		// Each backend is called for its own volume only, one Fence call per
		// enforcement pass. A pass the other pool's report triggers before
		// the cache shows this pool's own entry may fence once more; after
		// that the calls stop, where two pools taking turns never would.
		Consistently(func(g Gomega) {
			bothEnforced(g)
			g.Expect(a.calls.fencedVolumes()).To(SatisfyAll(HaveEach(Equal(string(volA.UID))), WithTransform(func(s []string) int { return len(s) }, BeNumerically("<=", 2))),
				"pool a's backend is called for pool a's volume, and the calls stop")
			g.Expect(b.calls.fencedVolumes()).To(SatisfyAll(HaveEach(Equal(string(volB.UID))), WithTransform(func(s []string) int { return len(s) }, BeNumerically("<=", 2))),
				"pool b's backend is called for pool b's volume, and the calls stop")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		for _, name := range []string{enforcerA, enforcerB} {
			Expect(f.ManagedFields).To(ContainElement(SatisfyAll(
				HaveField("Manager", runtimev1alpha1.FenceEnforcerFieldManager(name)),
				HaveField("Subresource", "status"),
			)), "the entry of %s is its own manager's", name)
		}
	})

	It("leaves alone a Fence that does not name it, and the volumes of other pools", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := available(b, ns)
		f := newFence(ns, []runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, UpToEpoch: 1, Pool: "vpool-other"}},
			runtimev1alpha1.VolumePoolEnforcer("vpool-other"))

		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, runtimev1alpha1.VolumePoolEnforcer(b.pool))).To(BeNil())
			g.Expect(b.calls.count(fenceCall)).To(BeZero())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("reports Failed while the backend refuses, and Enforced once it accepts", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(fenceCall, status.Error(codes.InvalidArgument, "fence refused"))
		b.start()
		vol := available(b, ns)
		mine := runtimev1alpha1.VolumePoolEnforcer(b.pool)
		f := newFence(ns, []runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, UpToEpoch: 2, Pool: b.pool}}, mine)

		Eventually(func(g Gomega) {
			e := entryOf(g, f, mine)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			g.Expect(e.Message).To(ContainSubstring("fence refused"))
		}).Should(Succeed())

		b.calls.failWith(fenceCall, nil)
		Eventually(func(g Gomega) {
			g.Expect(entryOf(g, f, mine).Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
	})

	It("fences again for a Fence whose spec grew, and never for a Complete one, though its deletion raises the number too", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := available(b, ns)
		mine := runtimev1alpha1.VolumePoolEnforcer(b.pool)
		f := newFence(ns, []runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, UpToEpoch: 2, Pool: b.pool}}, mine)
		enforcedFor := func(generation int64) {
			Eventually(func(g Gomega) {
				e := entryOf(g, f, mine)
				g.Expect(e).NotTo(BeNil())
				g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
				g.Expect(e.ObservedGeneration).To(Equal(generation))
				g.Expect(f.Generation).To(Equal(generation))
			}).Should(Succeed())
		}
		enforcedFor(1)
		calls := b.calls.count(fenceCall)

		const hold = "test.ectobase.dev/hold"
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			controllerutil.AddFinalizer(f, hold)
			f.Spec.LostHosts = append(f.Spec.LostHosts, runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "x1"})
			g.Expect(central.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
		DeferCleanup(func() {
			Eventually(func(g Gomega) {
				if err := central.Get(ctx, client.ObjectKeyFromObject(f), f); err == nil && controllerutil.RemoveFinalizer(f, hold) {
					g.Expect(central.Update(ctx, f)).To(Succeed())
				}
			}).Should(Succeed())
		})
		enforcedFor(2)
		Expect(b.calls.count(fenceCall)).To(BeNumerically(">", calls))
		calls = b.calls.count(fenceCall)

		done := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithConditions(
			metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonEnforced).WithMessage("enforced").WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, done, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
		Expect(central.Delete(ctx, f)).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, mine).ObservedGeneration).To(BeNumerically("<", f.Generation))
			g.Expect(b.calls.count(fenceCall)).To(Equal(calls))
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("counts a volume its backend does not have as fenced", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(fenceCall, status.Error(codes.NotFound, "no such volume"))
		b.start()
		mine := runtimev1alpha1.VolumePoolEnforcer(b.pool)
		f := newFence(ns, []runtimev1alpha1.FenceVolume{{VolumeUID: types.UID("gone"), UpToEpoch: 2, Pool: b.pool}}, mine)

		Eventually(func(g Gomega) {
			e := entryOf(g, f, mine)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
	})
})
