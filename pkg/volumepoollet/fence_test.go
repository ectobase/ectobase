// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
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
		Expect(f.Status.Enforcers).To(HaveLen(1), "the volumepoollet reports its own entry only")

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
