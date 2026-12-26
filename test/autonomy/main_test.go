// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package autonomy_test

import (
	"context"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The main case of M5. Its timeline is printed, and written to the file that
// ECTOBASE_TIMELINE names.
var _ = Describe("a delegated Machine whose host is lost while central is stopped", func() {
	It("gets its disk and its address on another host from the cell alone, and central only takes over the report", func(ctx SpecContext) {
		m := newMachine(ctx, "main")
		first := m.starts(ctx)
		var before = central.assignments(ctx, Default, m)
		Expect(before).To(HaveLen(1))

		var asg *runtimev1alpha1.MachineInstance
		Eventually(func(g Gomega) {
			asg = m.assignment(ctx, g)
			g.Expect(asg.Status.Execution).NotTo(BeNil())
			g.Expect(asg.Status.Execution.HostRef).NotTo(BeNil(), "the record names the host a moment after the VM runs there")
		}).Should(Succeed())
		t := watch.follow(m, asg)
		DeferCleanup(func() { t.print("A delegated Machine loses its host while central is stopped") })
		t.note("The Machine runs on %s with one volume and one interface. Central gave the cell epochs %d to %d.",
			first.name, first.epoch, before[0].Spec.Delegation.UpToEpoch)

		By("stopping central")
		central.stop(ctx)
		DeferCleanup(func(ctx SpecContext) { ensureCentral(ctx) })
		t.note("Central's API servers and controllers have exited.")

		By("losing the host")
		first.lose()
		t.note("%s is cut off from the cell. Its VM is not touched.", first.name)
		second := m.runsAt(ctx, first.epoch+1)
		Expect(second.name).NotTo(Equal(first.name))
		Expect(m.cellFences(ctx, Default)).To(Equal([]string{"2 HostLost"}))

		By("the old epoch, at both backends")
		Expect(first.running(ctx, Default)).To(ConsistOf(first.vm), "nobody could stop the old VM")
		first.refused(ctx, eristatus.ReasonFenced)
		t.note("The old VM still runs on %s. The calls that gave epoch %d its access were made again, and both backends refused them as fenced.", first.name, first.epoch)
		central.expectUntouched()
		t.note("Nothing listens at central's addresses, and nothing was written to its etcd since it stopped.")

		By("starting central again")
		central.start(ctx)
		t.note("Central's API servers and controllers are started again.")
		expectConnected(ctx)
		m.takeover(ctx, before[0], second)
		t.note("Central shows epoch %d on %s, as the cell reports it. Its own epoch is still %d, its assignment is the same, and it made no Fence.",
			second.epoch, second.name, before[0].Spec.Epoch)

		By("an operator taking the host back")
		first.back(ctx)
		Expect(second.running(ctx, Default)).To(ConsistOf(second.vm))
		t.note("An operator took %s back. It has removed the old VM.", first.name)
		t.end()
		m.remove(ctx)
	})
})

// ensureCentral starts central if a spec that failed left it stopped.
func ensureCentral(ctx context.Context) {
	GinkgoHelper()
	if !central.up() {
		central.seen()
		Expect(central.env.ControlPlane.GetAPIServer().Start()).To(Succeed())
		central.startAPI()
		central.startControllers()
		expectConnected(ctx)
	}
}

var _ = Describe("the monitor", func() {
	It("fails on a second holder, and on a watermark that goes down", func() {
		m := newMonitor(func() bool { return true })
		violate(m)
		Expect(m.violations()).To(ConsistOf(
			"the storage backend has 2 holders of v that are not fenced: a.1, a.2",
			"the watermark of v at the storage backend went from 5 down to 3",
		))
	})
})

// settle is how long a spec looks at something that must not happen.
const settle = 5 * time.Second
