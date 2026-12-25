// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// removePool deletes the VolumePool pool of a spec, and waits until no host of the
// golden cell has a report of it: a pool that nobody serves is never Ready there,
// and later specs count the cell's reports.
func removePool(ctx context.Context, pool string) {
	GinkgoHelper()
	Expect(client.IgnoreNotFound(central.Delete(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: pool}}))).To(Succeed())
	Eventually(func(g Gomega) {
		l := &runtimev1alpha1.HostProviderStatusList{}
		g.Expect(golden.List(ctx, l)).To(Succeed())
		for _, r := range l.Items {
			g.Expect(r.Spec.ProviderRef.Name).NotTo(Equal(pool))
		}
	}).Should(Succeed())
}

// A Machine is delegated to a cell only once the providers of all it has are
// registered and can serve that. Until then it takes no epoch, and nothing of it is
// anywhere but in central.
var _ = Describe("a VolumePool registered after its Machine", func() {
	ctx := context.Background()

	It("holds the Machine back, naming the pool, and lets it run once the pool is registered", func() {
		const pool, provisioner = "vpool-late", "late.storage.ectobase.dev"
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "latepool-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		machineClass := machineClass("latepool", "100m", "64Mi")
		// No pool offers the class: the volume scheduler places none of it.
		volumeClass := &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: "latepool"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: provisioner}}
		for _, obj := range []client.Object{machineClass, volumeClass} {
			Expect(central.Create(ctx, obj)).To(Succeed())
			DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, obj)) })
		}
		DeferCleanup(removePool, pool)

		By("a Volume on a pool that is not registered, and its Machine")
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "late"}, Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: volumeClass.Name}, Size: resource.MustParse("1Gi")}}
		Expect(central.Create(ctx, vol)).To(Succeed())
		Eventually(func() error {
			if err := central.Get(ctx, client.ObjectKeyFromObject(vol), vol); err != nil {
				return err
			}
			vol.Status.VolumePoolRef = &storagev1alpha1.LocalObjectReference{Name: pool}
			return central.Status().Update(ctx, vol)
		}).Should(Succeed())
		m := createMachineOn(ns.Name, "late", machineClass.Name, "", goldenOnly, dataVolume(vol.Name))

		By("the Machine held back, naming the pool")
		held := func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.Epoch).To(BeZero())
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionDelegationReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonNoProvider), c.Message)
			g.Expect(c.Message).To(ContainSubstring("pool " + pool + " is not registered"))
			for _, c := range []client.Client{central, golden} {
				g.Expect(c.Get(ctx, assignmentKey(m), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
				g.Expect(c.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "late.e1.data"}, &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
			}
		}
		Eventually(held).Should(Succeed())
		Consistently(held).WithTimeout(hostLease / 2).Should(Succeed())

		By("the pool registered, and served: the Machine runs, and its grants name the pool")
		cfg := testenv.RegisterVolumePool(ctx, central, centralCfg, pool, pool)
		// On the suite's backend: the hosts' volume plugins stage only what that
		// one authorized.
		teststorage.Serve(cfg, pool, provisioner, storage.Backend, testenv.NewProviderCells(ctx, central, pool, runtimev1alpha1.VolumePoolEnforcer(pool)))
		registered := &storagev1alpha1.VolumePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: pool}, registered)).To(Succeed())
		waitRunning(m, 1)
		releaseAtEnd(m, vol, goldenHosts)
		served := &runtimev1alpha1.StorageProviderReference{Name: pool, UID: registered.UID}
		Expect(volumeGrant(Default, m, 1).Spec.StorageProviderRef).To(Equal(served))
		base := &runtimev1alpha1.VolumeAttachment{}
		Expect(golden.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "late.e1.data"}, base)).To(Succeed())
		Expect(base.Spec.StorageProviderRef).To(Equal(served))
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(m.Status.Conditions, computev1alpha1.ConditionDelegationReady)).To(BeTrue())
		}).Should(Succeed())
	})
})
