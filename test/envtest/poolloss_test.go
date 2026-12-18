// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// otherPool is the second pool the pool loss spec starts.
const otherPool = "pool-b"

// startOtherPool boots a second pool cluster serving otherPool, labelled
// golden=pool-b in central, with its own broker and one fake host, host-b1,
// until the spec ends, and returns that host once the pool reports room.
func startOtherPool(ctx context.Context) *fakeHost {
	return startPool(ctx, otherPool, "host-b1")
}

// startPool boots a pool cluster serving the pool name, labelled
// golden=<name> in central, with its own broker and one fake host,
// hostName, until the spec ends, and returns that host once the pool
// reports room. mutate adjusts the host before its computelet starts.
func startPool(ctx context.Context, name, hostName string, mutate ...func(*fakeHost)) *fakeHost {
	c, cfg := testenv.StartPool(scheme)
	Expect(c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultHostLeaseNamespace}})).To(Succeed())
	mp := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"golden": name}}}
	Expect(central.Create(ctx, mp)).To(Succeed())
	stopBroker := startBroker(cfg, name)
	h := newFakeHost(hostName, name, c, cfg)
	for _, m := range mutate {
		m(h)
	}
	h.start()
	DeferCleanup(func(ctx SpecContext) {
		h.stop()
		stopBroker()
		// Nothing renews the pool's Lease any more: remove the pool and its
		// Lease before the lifecycle controller declares it Lost.
		Expect(client.IgnoreNotFound(central.Delete(ctx, mp))).To(Succeed())
		Expect(client.IgnoreNotFound(central.Delete(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
			Namespace: runtimev1alpha1.DefaultPoolLeaseNamespace, Name: runtimev1alpha1.PoolLeaseName(name),
		}}))).To(Succeed())
	})
	Eventually(func(g Gomega) {
		got := &computev1alpha1.MachinePool{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, got)).To(Succeed())
		g.Expect(got.Status.Classes).To(ContainElement(computev1alpha1.MachinePoolClassStatus{Name: "small", Allocatable: 2, Allocated: 0}))
	}).Should(Succeed())
	return h
}

var _ = Describe("pool loss", func() {
	ctx := context.Background()

	It("moves a Machine whose pool is lost to another pool, releasing the Volume the dead pool held through the fence", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "pool-loss-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		either := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key: "golden", Operator: metav1.LabelSelectorOpIn, Values: []string{goldenPool, otherPool},
		}}}
		m := waitRunning(recoveryMachine(ns.Name, "far", "small", vol, either), 1)
		first := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("far.e1.data"), first)).To(Succeed())
		Expect(first.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, goldenPool), "the second pool does not exist yet")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		zombieHost := hostNamed(hosts, m.Status.Host)

		By("starting a second pool cluster, pool-b, with its broker and one host")
		hostB := startOtherPool(ctx)
		allHosts := func() []*fakeHost { return append(slices.Clone(hosts), hostB) }
		violation := atMostOneHolder(vol, allHosts)

		By("stopping pool-a's broker; its computelets, and the Machine's machine, run on")
		stopGoldenBroker()
		back := false
		DeferCleanup(func() {
			if !back {
				startGoldenBroker()
				poolReturnsToService(goldenPool)
			}
		})
		Eventually(func(g Gomega) {
			mp := &computev1alpha1.MachinePool{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: goldenPool}, mp)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(mp.Status.Conditions, computev1alpha1.ConditionLost)).To(BeTrue())
		}).WithTimeout(recoveryTimeout).Should(Succeed())

		m = waitRunning(m, 2)
		Expect(m.Status.Host).To(Equal(hostB.name))
		expectFenced(ns.Name, "far.e1", runtimev1alpha1.FenceReasonPoolLost, zombieHost.storageAddresses, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("far.e2"), inst)).To(Succeed())
		Expect(inst.Spec.PoolRef.Name).To(Equal(otherPool))
		Expect(inst.Spec.PreviousPoolRef.Name).To(Equal(goldenPool), "preferred, but Lost")

		By("releasing epoch 1's Volume lock, which pool-a's broker can never release, through the fence")
		second := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("far.e2.data"), second)).To(Succeed())
		Expect(second.Spec.Epoch).To(Equal(first.Spec.Epoch + 1))
		Eventually(central.Get).WithArguments(ctx, key("far.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(storage.Backend.AttachmentIDs).Should(Equal([]string{string(second.UID)}))
		// A fresh read: the holder monitor reads vol while it runs.
		locked := &storagev1alpha1.Volume{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), locked)).To(Succeed())
		Expect(locked.Status.AttachmentEpoch).To(Equal(second.Spec.Epoch))
		Expect(machineOn(Default, zombieHost, m)).To(BeTrue(), "the zombie runs on, cut off at the backend")

		By("starting pool-a's broker again: it deletes the epoch-1 copy, and the zombie goes")
		startGoldenBroker()
		poolReturnsToService(goldenPool)
		back = true
		Eventually(pool.Get).WithArguments(ctx, key("far.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(func(g Gomega) {
			for _, h := range hosts {
				g.Expect(machineOn(g, h, m)).To(BeFalse(), h.name)
			}
		}).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, hostB.client, allHosts())
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{})).To(Satisfy(apierrors.IsNotFound))
	})
})

// poolReturnsToService puts the MachinePool name back in service as an
// operator would, once its broker renews its Lease again: it clears Lost.
func poolReturnsToService(name string) {
	ctx := context.Background()
	Eventually(func(g Gomega) {
		lease := &coordinationv1.Lease{}
		g.Expect(central.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultPoolLeaseNamespace, Name: runtimev1alpha1.PoolLeaseName(name)}, lease)).To(Succeed())
		g.Expect(testenv.LeaseLive(lease, time.Now())).To(BeTrue())
	}).Should(Succeed())
	lost := func(g Gomega) bool {
		mp := &computev1alpha1.MachinePool{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, mp)).To(Succeed())
		return meta.IsStatusConditionTrue(mp.Status.Conditions, computev1alpha1.ConditionLost)
	}
	Eventually(func(g Gomega) {
		if lost(g) {
			clear := computeac.MachinePool(name).WithStatus(computeac.MachinePoolStatus().WithConditions(returned()))
			g.Expect(central.Status().Apply(ctx, clear, client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
		}
		g.Consistently(func(g Gomega) { g.Expect(lost(g)).To(BeFalse()) }).
			WithTimeout(poolGrace + time.Second).WithPolling(200 * time.Millisecond).Should(Succeed())
	}).WithTimeout(30 * time.Second).Should(Succeed())
}
