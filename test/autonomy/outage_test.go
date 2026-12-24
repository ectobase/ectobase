// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package autonomy_test

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// One outage of central, with what happens in the cell during it. Each spec has
// a Machine of its own, which was there before.
var _ = Describe("a cell while central is stopped", Ordered, func() {
	var drained, restarted, waiting, beside, plain, returning *machine
	all := func() []*machine { return []*machine{drained, restarted, waiting, beside, returning} }
	places := map[*machine]*placement{}
	before := map[*machine]runtimev1alpha1.MachineInstance{}

	BeforeAll(func(ctx SpecContext) {
		for name, m := range map[string]**machine{"drained": &drained, "restarted": &restarted, "waiting": &waiting, "beside": &beside, "returning": &returning} {
			*m = newMachine(ctx, name, delegatedClass)
		}
		plain = newMachine(ctx, "plain", plainClass)
		for _, m := range all() {
			places[m] = m.starts(ctx)
			before[m] = central.assignments(ctx, Default, m)[0]
		}
		places[plain] = plain.runsAt(ctx, 1)
		DeferCleanup(func(ctx SpecContext) {
			ensureCentral(ctx)
			for _, m := range append(all(), plain) {
				m.remove(ctx)
			}
		})
		central.stop(ctx)
	})

	// movesOn waits until m runs on another host at its next epoch, and checks
	// that the epoch before has no access any more: for fence, "" if its host let
	// go by itself.
	movesOn := func(ctx context.Context, m *machine, fence string) {
		GinkgoHelper()
		old := places[m]
		places[m] = m.runsAt(ctx, old.epoch+1)
		Expect(places[m].name).NotTo(Equal(old.name))
		if fence == "" {
			old.refused(ctx, eristatus.ReasonStaleEpoch)
			Expect(m.cellFences(ctx, Default)).To(BeEmpty())
			return
		}
		old.refused(ctx, eristatus.ReasonFenced)
		Expect(m.cellFences(ctx, Default)).To(Equal([]string{fence}))
	}

	It("moves a Machine off a host that is drained", func(ctx SpecContext) {
		old := places[drained]
		old.drain(ctx, true)
		movesOn(ctx, drained, "")
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: old.name}, h)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionDrained)).To(BeTrue())
			g.Expect(old.running(ctx, g)).To(BeEmpty())
		}).Should(Succeed())
		old.drain(ctx, false)
		central.expectUntouched()
	})

	It("finishes a recovery during which both providers restart", func(ctx SpecContext) {
		old := places[restarted]
		release := volumes.HoldCall("Fence", restarted.volume)
		defer release()
		old.lose()
		Eventually(volumes.Holding("Fence", restarted.volume)).WithTimeout(recoveryTimeout).Should(BeClosed(), "the storage provider is in the middle of the Fence")

		storageProvider.stop()
		networkProvider.stop()
		volumes.Restart()
		network.Restart()
		Expect(restarted.epoch(ctx, Default)).To(Equal(old.epoch), "no epoch follows before the Fence is complete")
		storageProvider.start()
		networkProvider.start()
		release()
		movesOn(ctx, restarted, "2 HostLost")
		central.expectUntouched()
		old.back(ctx)
	})

	It("waits with a recovery for a provider that is not there, says so, and finishes it once that is back", func(ctx SpecContext) {
		old := places[waiting]
		storageProvider.stop()
		defer storageProvider.start()
		old.lose()
		waits := func(g Gomega) {
			c := waiting.localRecovery(ctx, g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonWaitingForFence))
			g.Expect(c.Message).To(ContainSubstring(runtimev1alpha1.VolumePoolEnforcer(pool)))
			g.Expect(c.Message).NotTo(ContainSubstring(plugin), "the network provider has answered")
		}
		Eventually(waits).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			waits(g)
			g.Expect(waiting.epoch(ctx, g)).To(Equal(old.epoch))
		}).WithTimeout(settle).Should(Succeed())

		storageProvider.start()
		movesOn(ctx, waiting, "2 HostLost")
		Eventually(func(g Gomega) { g.Expect(waiting.localRecovery(ctx, g)).To(BeNil()) }).Should(Succeed())
		central.expectUntouched()
		old.back(ctx)
	})

	It("recovers no undelegated Machine, whose host is lost with that of a delegated one", func(ctx SpecContext) {
		places[plain].lose()
		old := places[beside]
		old.lose()
		movesOn(ctx, beside, "2 HostLost")
		Eventually(func(g Gomega) { g.Expect(places[plain].lost(ctx, g)).To(BeTrue()) }).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(plain.inCell(ctx, g)).To(HaveLen(1))
			g.Expect(plain.instance(ctx, g, 1).Spec.HostRef.Name).To(Equal(places[plain].name))
			g.Expect(plain.cellFences(ctx, g)).To(BeEmpty())
			g.Expect(volumes.Usable(places[plain].disk)).To(BeTrue(), "nobody fenced it")
			g.Expect(plain.route()).To(Equal(places[plain].nic))
		}).WithTimeout(2 * settle).Should(Succeed())
		central.expectUntouched()
		old.back(ctx)
	})

	It("finishes a recovery once, during which central comes back", func(ctx SpecContext) {
		old := places[returning]
		release := volumes.HoldCall("Fence", returning.volume)
		defer release()
		old.lose()
		Eventually(volumes.Holding("Fence", returning.volume)).WithTimeout(recoveryTimeout).Should(BeClosed())

		central.start(ctx)
		expectConnected(ctx)
		Expect(returning.epoch(ctx, Default)).To(Equal(old.epoch), "the recovery is still under way")
		time.Sleep(settle) // central's controllers see the lost host's Machine
		Expect(central.fences(ctx, Default, returning)).To(BeEmpty())
		release()
		movesOn(ctx, returning, "2 HostLost")

		By("central taking over the report of every Machine")
		for _, m := range all() {
			m.takeover(ctx, before[m], places[m])
		}
		By("central recovering the undelegated Machine, as it always did")
		was := places[plain]
		places[plain] = plain.runsAt(ctx, 2)
		Expect(central.fences(ctx, Default, plain)).To(HaveLen(1))
		Expect(volumes.Usable(was.disk)).To(BeFalse())
		was.back(ctx)
		old.back(ctx)
	})
})
