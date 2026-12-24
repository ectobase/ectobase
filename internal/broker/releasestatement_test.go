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
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// What a host says when it lets go of a volume (AnnotationReleaseStatement, M5
// contracts, section 13) reaches the provider: the computelet writes it on the
// copy, the broker carries it, unread, to the central grant before it drops its
// own hold, and the volumeprovider unpublishes with it. Every other way a grant
// is let go (a lost host's forced release, central dropping the hold in the
// cell's place) unpublishes without one.
var _ = Describe("what a host says of a volume it let go", func() {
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

	// said is what a plugin signs, as the computelet writes it. Nothing on the
	// way to the backend reads it.
	said := func() string {
		GinkgoHelper()
		text, err := statement.Encode(&corev1alpha1.SignedStatement{Statement: []byte("let go")})
		Expect(err).NotTo(HaveOccurred())
		return text
	}

	// bound delivers name's root grant, binds its instance copy to a host of
	// its own (named name) and labels the grant copy for it, both held by that
	// host, as the host scheduler does. It returns the copy, showing the
	// binding central recorded, the host's client and the central grant.
	bound := func(name string) (*runtimev1alpha1.VolumeAttachment, client.Client, *runtimev1alpha1.VolumeAttachment) {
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
		Expect(cellEnv.Hold(ctx, pool, scheme, replica)).To(Succeed())
		listHost(ctx, *replica.Spec.HostRef)
		Expect(testenv.LabelVolume(ctx, pool, copied, *replica.Spec.HostRef)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key(grant), copied)).To(Succeed())
			g.Expect(copied.Status.HostBinding).NotTo(BeNil())
			g.Expect(copied.Status.HostBinding.HostRef).To(Equal(*replica.Spec.HostRef))
			g.Expect(central.Get(ctx, key(grant), original)).To(Succeed())
			g.Expect(original.Status.HostBinding).To(Equal(copied.Status.HostBinding))
		}).WithTimeout(time.Minute).Should(Succeed())
		return copied, as(cellEnv.HostConfig(name)), original
	}

	// held is bound, and deletes the central grant: the copy is deleted, and
	// the grant kept. It returns the grant's attachment id (its UID) for it.
	held := func(name string) (*runtimev1alpha1.VolumeAttachment, client.Client, string) {
		GinkgoHelper()
		copied, host, original := bound(name)
		grant := original.Name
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
		Expect(storage.Backend.Unpublished(string(original.UID))).To(BeFalse(), "unpublished while its host held it")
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

	It("is what the provider unpublishes with", func() {
		copied, host, att := held("web")
		By("the computelet letting go of the copy after Unstage: its finalizer and the statement, in one write")
		Expect(applyutil.DropFinalizer(ctx, host, host, copied, runtimev1alpha1.FinalizerComputelet,
			applyutil.WithAnnotation(runtimev1alpha1.ReleaseStatementKey(copied.Status.HostBinding.Revision), said()))).To(Succeed())
		gone(copied)
		Expect(storage.Backend.Unpublished(att)).To(BeTrue())
		Expect(storage.Backend.Stated(att)).To(BeTrue(), "Unpublish without the host's statement")
	})

	It("reaches central while the host still holds the copy, as a live migration's source", func() {
		copied, host, original := bound("live")
		k, text := runtimev1alpha1.ReleaseStatementKey(copied.Status.HostBinding.Revision), said()
		Expect(applyutil.AnnotateHeld(ctx, host, host, copied, runtimev1alpha1.FinalizerComputelet, applyutil.WithAnnotation(k, text))).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(original), original)).To(Succeed())
			g.Expect(original.Annotations).To(HaveKeyWithValue(k, text))
			g.Expect(original.DeletionTimestamp).To(BeNil())
			g.Expect(original.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerBroker))
		}).Should(Succeed())
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(copied), copied)).To(Succeed())
		Expect(copied.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
	})

	It("is missing after a release in the host's place", func() {
		// As the cell controller manager's forced release of a lost host's
		// copy does: its admission takes the finalizer's removal alone
		// (cellcontrollers, TestControllerManager).
		copied, host, att := held("db")
		By("the copy's finalizer dropped alone")
		Expect(applyutil.DropFinalizer(ctx, host, host, copied, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
		gone(copied)
		Expect(storage.Backend.Unpublished(att)).To(BeTrue())
		Expect(storage.Backend.Stated(att)).To(BeFalse(), "Unpublish with a statement nobody made")
	})

	It("is not carried to a grant whose hold central dropped in the cell's place", func() {
		copied, host, att := held("app")
		By("the lifecycle controller dropping the broker's hold, as on a Fence or a lost target")
		original := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("app.e1.root"), original)).To(Succeed())
		Expect(applyutil.DropFinalizer(ctx, central, central, original, runtimev1alpha1.FinalizerBroker)).To(Succeed())
		Eventually(func(g Gomega) { g.Expect(storage.Backend.Unpublished(att)).To(BeTrue()) }).Should(Succeed())
		By("the host letting go of the copy afterwards: its statement stays in the cell")
		Expect(applyutil.DropFinalizer(ctx, host, host, copied, runtimev1alpha1.FinalizerComputelet,
			applyutil.WithAnnotation(runtimev1alpha1.ReleaseStatementKey(copied.Status.HostBinding.Revision), said()))).To(Succeed())
		gone(copied)
		Expect(storage.Backend.Stated(att)).To(BeFalse(), "a statement after central let the grant go in the cell's place")
	})
})
