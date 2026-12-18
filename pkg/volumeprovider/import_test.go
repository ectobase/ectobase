// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("sourced volumes", func() {
	const ref = "registry.example.com/disks/ubuntu:24.04"

	// newSourcedVolume creates a 10Gi Volume of b's class imported from
	// ref, with the pull Secret pullSecret unless it is empty, placed on b's
	// pool as the volume scheduler would place it.
	newSourcedVolume := func(namespace string, b *backend, pullSecret string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "data", Labels: map[string]string{storagev1alpha1.LabelVolumePool: b.pool}},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: b.class},
				Size:           resource.MustParse("10Gi"),
				Source:         &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{Reference: ref}},
			},
		}
		if pullSecret != "" {
			vol.Spec.Source.Image.PullSecretRef = &storagev1alpha1.LocalObjectReference{Name: pullSecret}
		}
		Expect(central.Create(ctx, vol)).To(Succeed())
		place := storageac.Volume(vol.Name, namespace).WithUID(vol.UID).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(b.pool)))
		Expect(central.Status().Apply(ctx, place, client.FieldOwner("test-volume-scheduler"), client.ForceOwnership)).To(Succeed())
		return vol
	}
	// newPullSecret creates regcred in namespace, holding alice's
	// credentials for registry.example.com.
	newPullSecret := func(namespace string) {
		Expect(central.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "regcred"},
			Type:       corev1.SecretTypeDockerConfigJson,
			Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(fmt.Sprintf(
				`{"auths":{"registry.example.com":{"username":%q,"password":%q}}}`, "alice", "pw"))},
		})).To(Succeed())
	}
	expectStatus := func(vol *storagev1alpha1.Volume, phase storagev1alpha1.VolumePhase, reason string) {
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vol).Reason).To(Equal(reason))
			g.Expect(vol.Status.Phase).To(Equal(phase))
		}).Should(Succeed())
	}

	It("imports a sourced Volume: Provisioning and Importing, polled, then Available", func() {
		b := newBackend(func(f *fake.VolumeRuntime) { f.ImportDelay = 3 * time.Second })
		ns := newNamespace()
		b.start()
		vol := newSourcedVolume(ns, b, "")

		expectStatus(vol, storagev1alpha1.VolumePhaseProvisioning, storagev1alpha1.ReasonImporting)
		Expect(readyOf(Default, vol).Message).To(ContainSubstring(ref))
		expectStatus(vol, storagev1alpha1.VolumePhaseAvailable, storagev1alpha1.ReasonReady)
		Expect(b.calls.count(createVolume)).To(BeNumerically(">=", 2), "the import is polled by CreateVolume")
		Expect(b.volumes.Source(string(vol.UID)).GetOci().GetReference()).To(Equal(ref))
		Expect(b.volumes.Source(string(vol.UID)).GetOci().GetRegistryAuth()).To(BeNil(), "no pull Secret: an anonymous pull")
	})

	DescribeTable("fails a Volume whose import failed, with the mapped reason, and calls the backend no more",
		func(eriReason, reason string) {
			b := newBackend(func(f *fake.VolumeRuntime) { f.FailImport(ref, eriReason, "injected") })
			ns := newNamespace()
			b.start()
			vol := newSourcedVolume(ns, b, "")

			expectStatus(vol, storagev1alpha1.VolumePhaseFailed, reason)
			Expect(readyOf(Default, vol).Message).To(Equal("injected"))
			settled := b.calls.count(createVolume)
			Consistently(func() int { return b.calls.count(createVolume) }).WithTimeout(3 * time.Second).Should(Equal(settled))
		},
		Entry("too large", eristatus.ReasonSourceTooLarge, storagev1alpha1.ReasonSourceTooLarge),
		Entry("rejected", eristatus.ReasonSourceInvalid, storagev1alpha1.ReasonSourceRejected),
		Entry("not pulled", "", storagev1alpha1.ReasonSourcePullFailed),
	)

	It("refuses a sourced Volume on a pool whose backend does not import OCI disks", func() {
		b := newBackend(func(f *fake.VolumeRuntime) {
			f.Capabilities = map[string]string{volumeprovider.CapabilityVolumeDrivers: "fake"}
		})
		ns := newNamespace()
		b.start()
		vol := newSourcedVolume(ns, b, "")

		expectStatus(vol, storagev1alpha1.VolumePhasePending, storagev1alpha1.ReasonSourceInvalid)
		Expect(readyOf(Default, vol).Message).To(Equal(volumeprovider.SourceRefused(b.pool)))
		Consistently(func() int { return b.calls.count(createVolume) }).WithTimeout(3 * time.Second).Should(BeZero())
	})

	It("passes the credentials of its pull Secret for the reference's registry", func() {
		b := newBackend()
		ns := newNamespace()
		newPullSecret(ns)
		b.start()
		vol := newSourcedVolume(ns, b, "regcred")

		expectStatus(vol, storagev1alpha1.VolumePhaseAvailable, storagev1alpha1.ReasonReady)
		auth := b.volumes.Source(string(vol.UID)).GetOci().GetRegistryAuth()
		Expect(auth.GetUsername()).To(Equal("alice"))
		Expect(auth.GetPassword()).To(Equal("pw"))
	})

	It("finishes an import whose pull Secret is deleted while it runs", func() {
		b := newBackend(func(f *fake.VolumeRuntime) { f.ImportDelay = 3 * time.Second })
		ns := newNamespace()
		newPullSecret(ns)
		b.start()
		vol := newSourcedVolume(ns, b, "regcred")

		expectStatus(vol, storagev1alpha1.VolumePhaseProvisioning, storagev1alpha1.ReasonImporting)
		Expect(central.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "regcred"}})).To(Succeed())
		expectStatus(vol, storagev1alpha1.VolumePhaseAvailable, storagev1alpha1.ReasonReady)
		Expect(b.volumes.Source(string(vol.UID)).GetOci().GetRegistryAuth().GetUsername()).To(Equal("alice"),
			"the import started with the Secret's credentials")
	})

	It("finishes an import grown while it runs, then grows the volume to its new size", func() {
		b := newBackend(func(f *fake.VolumeRuntime) { f.ImportDelay = 3 * time.Second })
		ns := newNamespace()
		b.start()
		vol := newSourcedVolume(ns, b, "")

		expectStatus(vol, storagev1alpha1.VolumePhaseProvisioning, storagev1alpha1.ReasonImporting)
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		vol.Spec.Size = resource.MustParse("20Gi")
		Expect(central.Update(ctx, vol)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, vol).Reason).To(Equal(storagev1alpha1.ReasonReady))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			g.Expect(vol.Status.Capacity.Cmp(resource.MustParse("20Gi"))).To(BeZero())
		}).Should(Succeed())
		Expect(b.calls.count(expandVolume)).To(BeNumerically(">=", 1), "grown by the expand path once Available")
	})

	It("reports a missing pull Secret, and imports once it exists", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		vol := newSourcedVolume(ns, b, "regcred")

		expectStatus(vol, storagev1alpha1.VolumePhasePending, storagev1alpha1.ReasonSourcePullFailed)
		Expect(readyOf(Default, vol).Message).To(ContainSubstring(ns + "/regcred"))
		Expect(b.calls.count(createVolume)).To(BeZero())

		newPullSecret(ns)
		expectStatus(vol, storagev1alpha1.VolumePhaseAvailable, storagev1alpha1.ReasonReady)
		Expect(b.volumes.Source(string(vol.UID)).GetOci().GetRegistryAuth().GetUsername()).To(Equal("alice"))
	})
})
