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
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// otherCell is the second cell the cell loss spec starts.
const otherCell = "cell-b"

// startOtherCell boots a second cell serving otherCell, labelled
// golden=cell-b in central, with its own broker and one fake host, host-b1,
// until the spec ends, and returns that host once the cell reports room.
func startOtherCell(ctx context.Context) *fakeHost {
	return startNamedCell(ctx, otherCell, "host-b1")
}

// startNamedCell boots the cell name, labelled golden=<name> in central,
// with its own three cell processes and one fake host, hostName, until the
// spec ends, and returns that host once the cell reports room and takes
// placement. mutate adjusts the host before its computelet starts.
func startNamedCell(ctx context.Context, name, hostName string, mutate ...func(*fakeHost)) *fakeHost {
	c, cell := testenv.StartCellClient(scheme)
	h := newFakeHost(hostName, c, cell)
	testenv.CreateCell(ctx, central, name, map[string]string{"golden": name}, h.elsewhere()...)
	stopBroker := startCell(cell, name)
	for _, m := range mutate {
		m(h)
	}
	h.start()
	DeferCleanup(func(ctx SpecContext) {
		h.stop()
		stopBroker()
		// Nothing renews the cell's heartbeat any more: retire and delete
		// the cell, so a later spec can make it again.
		testenv.DeleteCell(ctx, central, name)
	})
	Eventually(func(g Gomega) {
		got := &computev1alpha1.ComputeCell{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, got)).To(Succeed())
		g.Expect(got.Status.Classes).To(ContainElement(computev1alpha1.CellClassStatus{Name: "small", Allocatable: 2, Allocated: 0}))
	}).Should(Succeed())
	expectPlaceable(name)
	return h
}

var _ = Describe("cell loss", func() {
	ctx := context.Background()

	It("moves a Machine whose cell is lost to another cell, releasing the Volume the dead cell held through the fence", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "cell-loss-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		either := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key: "golden", Operator: metav1.LabelSelectorOpIn, Values: []string{goldenName, otherCell},
		}}}
		m := waitRunning(recoveryMachine(ns.Name, "far", "small", vol, either), 1)
		first := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("far.e1.data"), first)).To(Succeed())
		Expect(first.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, goldenName), "the second cell does not exist yet")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		zombieHost := hostNamed(hosts, m.Status.Host)

		By("starting a second cell, cell-b, with its broker and one host")
		hostB := startOtherCell(ctx)
		allHosts := func() []*fakeHost { return append(slices.Clone(hosts), hostB) }
		violation := atMostOneHolder(vol, allHosts)

		By("stopping cell-a's broker; its computelets, and the Machine's machine, run on")
		stopGoldenBroker()
		back := false
		DeferCleanup(func() {
			if !back {
				startGoldenBroker()
				cellReturnsToService(goldenName)
			}
		})
		var loss string
		Eventually(func(g Gomega) {
			cc := &computev1alpha1.ComputeCell{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: goldenName}, cc)).To(Succeed())
			loss = computev1alpha1.LossID(cc)
			g.Expect(loss).NotTo(BeEmpty())
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, key("far.e1"), &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound))
		}).WithTimeout(3*time.Second).Should(Succeed(), "nothing recovers across the loss before the operator confirms its exclusion")

		By("the operator confirming the exclusion of cell-a for that loss")
		cc := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: goldenName}, cc)).To(Succeed())
		testenv.AnnotateCell(ctx, central, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		m = waitRunning(m, 2)
		Expect(m.Status.Host).To(Equal(hostB.name))
		expectFenced(ns.Name, "far.e1", runtimev1alpha1.FenceReasonCellLost, zombieHost.storageAddresses, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("far.e2"), inst)).To(Succeed())
		Expect(inst.Spec.CellRef.Name).To(Equal(otherCell))
		Expect(inst.Spec.PreviousCellRef.Name).To(Equal(goldenName), "preferred, but Lost")

		By("releasing epoch 1's Volume lock, which cell-a's broker can never release, through the fence")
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

		By("starting cell-a's broker again: it deletes the epoch-1 copy, and the zombie goes")
		startGoldenBroker()
		cellReturnsToService(goldenName)
		back = true
		Eventually(golden.Get).WithArguments(ctx, key("far.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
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

// cellReturnsToService puts the ComputeCell name back in service as an
// operator would, once its cell's broker renews the heartbeat Lease again:
// it readmits the cell from its current loss, which clears Lost, and waits
// until the broker holds execution authority again.
func cellReturnsToService(name string) {
	ctx := context.Background()
	Eventually(func(g Gomega) {
		lease := &coordinationv1.Lease{}
		g.Expect(central.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(name)}, lease)).To(Succeed())
		g.Expect(testenv.LeaseLive(lease, time.Now())).To(BeTrue())
	}).Should(Succeed())
	lost := func(g Gomega) bool {
		cc := &computev1alpha1.ComputeCell{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, cc)).To(Succeed())
		return meta.IsStatusConditionTrue(cc.Status.Conditions, computev1alpha1.ConditionLost)
	}
	Eventually(func(g Gomega) {
		if lost(g) {
			cc := &computev1alpha1.ComputeCell{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, cc)).To(Succeed())
			testenv.AnnotateCell(ctx, central, cc, computev1alpha1.AnnotationReadmit, computev1alpha1.LossID(cc))
		}
		g.Consistently(func(g Gomega) { g.Expect(lost(g)).To(BeFalse()) }).
			WithTimeout(cellGrace + time.Second).WithPolling(200 * time.Millisecond).Should(Succeed())
	}).WithTimeout(30 * time.Second).Should(Succeed())
	if name == goldenName {
		Eventually(func(g Gomega) {
			id := &runtimev1alpha1.CellIdentity{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())
			g.Expect(id.Status.Authority).NotTo(BeNil())
			g.Expect(id.Status.Authority.ValidUntil).NotTo(BeNil(), "the readmitted cell regains its authority")
		}).WithTimeout(30 * time.Second).Should(Succeed())
	}
}
