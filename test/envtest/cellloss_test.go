// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// otherCell is the second cell that a spec starts (startOtherCell).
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
	cells.add(name, c)
	stopBroker := startCell(cell, name)
	for _, m := range mutate {
		m(h)
	}
	h.start()
	DeferCleanup(func(ctx SpecContext) {
		h.stop()
		stopBroker()
		cells.remove(name)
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
