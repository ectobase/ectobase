// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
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
