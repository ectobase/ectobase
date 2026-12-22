// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Live-migration plan LM5: an Unpublish carries holder_released only when
// the cell itself confirmed the grant's teardown. The computelet records it
// on the copy in the write that drops its finalizer (after Unstage); the
// broker carries it to the central grant in the write that drops its own
// hold; the volumeprovider unpublishes with it. Every other way a grant is
// let go (a lost host's forced release, central dropping the hold in the
// cell's place) unpublishes without it.
var _ = Describe("a volume grant's holder release", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "holder-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
	})

	// newMachine creates a Machine with a root volume only, on the served cell.
	newMachine := func(name string) {
		GinkgoHelper()
		Expect(central.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name + "-root"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
		Expect(central.Create(ctx, &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": servedCell}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: name + "-root"}},
				},
			},
		})).To(Succeed())
	}

	// as returns a client of the served cell as cfg's identity.
	as := func(cfg *rest.Config) client.Client {
		GinkgoHelper()
		c, err := client.New(cfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		return c
	}

	// held delivers name's root grant, binds its instance copy to a host of
	// its own (named name) and labels the grant copy for it, as the host
	// scheduler and the cell's binding do, and has that host's computelet
	// hold the copy with its finalizer, as it does once its machine uses
	// the disk. Then it deletes the central grant: the copy is deleted, and
	// the grant kept. It returns the copy, the host's client and the
	// grant's attachment id (its UID).
	held := func(name string) (*runtimev1alpha1.VolumeAttachment, client.Client, string) {
		GinkgoHelper()
		newMachine(name)
		grant := name + ".e1.root"
		copied, original := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.VolumeAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key(grant), copied)).To(Succeed())
			g.Expect(copied.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerBroker))
			g.Expect(central.Get(ctx, key(grant), original)).To(Succeed())
			g.Expect(original.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerBroker))
		}).Should(Succeed())

		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) })
		replica := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(name+".e1"), replica)).To(Succeed())
		Expect(testenv.Bind(ctx, pool, replica, name)).To(Succeed())
		listHost(ctx, *replica.Spec.HostRef)
		label := runtimeac.VolumeAttachment(grant, ns.Name).WithUID(copied.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: name}).
			WithAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(replica.Spec.HostRef.UID)})
		Expect(pool.Apply(ctx, label, client.FieldOwner("ectobase-host-binding"), client.ForceOwnership)).To(Succeed())
		host := as(cellEnv.HostConfig(name))
		Expect(host.Apply(ctx, runtimeac.VolumeAttachment(grant, ns.Name).WithUID(copied.UID).WithFinalizers(runtimev1alpha1.FinalizerComputelet),
			client.FieldOwner("ectobase-computelet"), client.ForceOwnership)).To(Succeed())

		Expect(central.Delete(ctx, original)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key(grant), copied)).To(Succeed())
			g.Expect(copied.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())
		Expect(copied.Finalizers).To(ContainElements(runtimev1alpha1.FinalizerBroker, runtimev1alpha1.FinalizerComputelet))
		Consistently(func(g Gomega) {
			got := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key(grant), got)).To(Succeed())
			g.Expect(got.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerBroker))
		}).WithTimeout(2 * time.Second).Should(Succeed())
		unpublished, _ := storage.Backend.Unpublished(string(original.UID))
		Expect(unpublished).To(BeFalse(), "unpublished while its host held it")
		return copied, host, string(original.UID)
	}

	// gone waits until the copy copied and its central original (the UID of
	// its central-uid label) are gone: the instance controller makes the
	// grant again, as the Machine still names its volume, and the broker
	// delivers that one.
	gone := func(copied *runtimev1alpha1.VolumeAttachment) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.VolumeAttachment{}
			if err := pool.Get(ctx, client.ObjectKeyFromObject(copied), got); err == nil {
				g.Expect(got.UID).NotTo(Equal(copied.UID), "the copy is still there")
			} else {
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}
			if err := central.Get(ctx, client.ObjectKeyFromObject(copied), got); err == nil {
				g.Expect(string(got.UID)).NotTo(Equal(copied.Labels[runtimev1alpha1.LabelCentralUID]), "the central grant is still there")
			} else {
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}
		}).Should(Succeed())
	}

	It("unpublishes with holder_released once the holder recorded its release on the copy", func() {
		copied, host, att := held("web")
		By("the computelet releasing the copy after Unstage: its finalizer and the record, in one write")
		Expect(applyutil.DropFinalizer(ctx, host, host, copied, runtimev1alpha1.FinalizerComputelet,
			applyutil.WithAnnotation(runtimev1alpha1.AnnotationHolderReleased, "true"))).To(Succeed())
		gone(copied)
		unpublished, released := storage.Backend.Unpublished(att)
		Expect(unpublished).To(BeTrue())
		Expect(released).To(BeTrue(), "Unpublish without holder_released after the holder's own release")
	})

	It("unpublishes without holder_released after a release that records nothing", func() {
		// As the cell controller manager's forced release of a lost host's
		// copy does: its admission takes the finalizer's removal alone
		// (cellcontrollers, TestForcedReleaseRecordsNoHolderRelease).
		copied, host, att := held("db")
		By("the copy's finalizer dropped alone")
		Expect(applyutil.DropFinalizer(ctx, host, host, copied, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
		gone(copied)
		unpublished, released := storage.Backend.Unpublished(att)
		Expect(unpublished).To(BeTrue())
		Expect(released).To(BeFalse(), "Unpublish with holder_released after a release that recorded nothing")
	})

	It("never records the release on a grant whose hold central dropped in the cell's place", func() {
		copied, host, att := held("app")
		By("the lifecycle controller dropping the broker's hold, as on a Fence or a lost target")
		original := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("app.e1.root"), original)).To(Succeed())
		Expect(applyutil.DropFinalizer(ctx, central, central, original, runtimev1alpha1.FinalizerBroker)).To(Succeed())
		Eventually(func(g Gomega) {
			unpublished, _ := storage.Backend.Unpublished(att)
			g.Expect(unpublished).To(BeTrue())
		}).Should(Succeed())
		By("the holder releasing the copy afterwards: its record stays in the cell")
		Expect(applyutil.DropFinalizer(ctx, host, host, copied, runtimev1alpha1.FinalizerComputelet,
			applyutil.WithAnnotation(runtimev1alpha1.AnnotationHolderReleased, "true"))).To(Succeed())
		gone(copied)
		_, released := storage.Backend.Unpublished(att)
		Expect(released).To(BeFalse(), "Unpublish with holder_released after central let the grant go in the cell's place")
	})
})
