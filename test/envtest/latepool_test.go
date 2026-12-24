// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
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

// A volume grant names its storage provider only once its VolumePool is
// registered. Until then no report can say whether the storage is ready, so
// the Machine is placed on no host.
var _ = Describe("a VolumePool registered after its Machine", func() {
	ctx := context.Background()

	It("holds the Machine back, naming the pool, and lets it run once the pool is registered", func() {
		const pool, provisioner = "vpool-late", "late.storage.ectobase.dev"
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "latepool-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
		machineClass := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "latepool"}, Spec: computev1alpha1.MachineClassSpec{
			Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
		}}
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
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "late"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: machineClass.Name}, CellSelector: goldenOnly,
			Volumes: []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}},
		}}
		Expect(central.Create(ctx, m)).To(Succeed())

		By("its grant Constrained, then Ready, as an unregistered provider would leave it")
		conn, err := proto.Marshal(&corev1alpha1.VolumeConnection{Driver: "fake"})
		Expect(err).NotTo(HaveOccurred())
		grant := &runtimev1alpha1.VolumeAttachment{}
		phase := func(p runtimev1alpha1.GrantPhase, context []byte) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, key("late.e1.data"), grant)).To(Succeed())
				if p == runtimev1alpha1.GrantPhaseReady {
					g.Expect(grant.Spec.CellRef).NotTo(BeNil())
				}
				grant.Status.Phase, grant.Status.Context = p, context
				g.Expect(central.Status().Update(ctx, grant)).To(Succeed())
			}).Should(Succeed())
		}
		phase(runtimev1alpha1.GrantPhaseConstrained, nil)
		phase(runtimev1alpha1.GrantPhaseReady, conn)

		By("the Machine refused, naming the pool")
		inst := &runtimev1alpha1.MachineInstance{}
		refused := func(g Gomega) {
			g.Expect(golden.Get(ctx, key("late.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).To(BeNil())
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			for _, c := range []*metav1.Condition{
				meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled),
				meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionHostScheduled),
			} {
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonProviderIneligible), c.Message)
				g.Expect(c.Message).To(And(ContainSubstring("VolumePool "+pool), ContainSubstring("not registered")))
			}
		}
		Eventually(refused).Should(Succeed())
		Consistently(refused).WithTimeout(hostLease / 2).Should(Succeed())
		copied := &runtimev1alpha1.VolumeAttachment{}
		Expect(golden.Get(ctx, key("late.e1.data"), copied)).To(Succeed())
		Expect(copied.Spec.StorageProviderRef).To(BeNil())

		By("the pool registered, and served: the grant copy names it, and the Machine runs")
		cfg := testenv.RegisterVolumePool(ctx, central, centralCfg, pool, pool)
		// On the suite's backend: the hosts' volume plugins stage only what that
		// one authorized.
		teststorage.Serve(cfg, pool, provisioner, storage.Backend)
		registered := &storagev1alpha1.VolumePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: pool}, registered)).To(Succeed())
		waitRunning(m, 1)
		Expect(golden.Get(ctx, key("late.e1.data"), copied)).To(Succeed())
		Expect(copied.Spec.StorageProviderRef).To(Equal(&runtimev1alpha1.StorageProviderReference{Name: pool, UID: registered.UID}))
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionHostScheduled)).To(BeNil())
		}).Should(Succeed())

		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
	})
})
