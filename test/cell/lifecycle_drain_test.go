// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The drain of a host inside a cell, which central has no part in: the VM
// stops, and then its epoch is left as one that was lost.
var _ = Describe("the drain of a host with delegated Machines", Ordered, ContinueOnFailure, func() {
	var cc *testenv.Cell
	BeforeAll(func() {
		cc = testenv.StartCell()
		cc.GrantAuthority(context.Background())
	})

	// moved: m runs at epoch, the host it left has nothing of it any more, and
	// nothing was cut off by address.
	moved := func(ctx context.Context, l *lab, m *labMachine, old *labHost, epoch int64) {
		GinkgoHelper()
		Expect(l.starts(ctx, m, epoch)).NotTo(Equal(old))
		l.settle(ctx)
		f := m.fences(ctx)[0]
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration))
		Expect(f.Spec.HostAddresses).To(BeEmpty())
		Expect(l.vm(m, epoch-1)).To(BeNil())
		Expect(m.executions(ctx)).To(HaveLen(1))
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf(fmt.Sprintf("c-disk.%d", epoch+2)))
		Expect(m.answers).To(BeEmpty())
	}

	DescribeTable("stops the VM, and starts it on another host, whatever the policy for losses is",
		func(ctx SpecContext, policy runtimev1alpha1.RecoveryPolicy) {
			l := newLab(ctx, cc, 2)
			m := l.deliver(ctx, func(i *runtimev1alpha1.MachineInstance) {
				i.Spec.Class.Recovery = &runtimev1alpha1.InstanceRecovery{Policy: policy}
			})
			old := l.starts(ctx, m, 6)
			l.drains(ctx, old, true)
			l.until(ctx, "the epoch is left", func() bool { return m.assignment(ctx).Status.Execution.FenceReason != "" })
			Expect(l.vm(m, 6).off).To(BeTrue(), "it stopped first")
			moved(ctx, l, m, old, 7)

			By("the other way round")
			l.drains(ctx, old, false)
			now := l.runs(m, 7)
			l.drains(ctx, now, true)
			moved(ctx, l, m, now, 8)
		},
		Entry("FenceAndRecover", runtimev1alpha1.RecoveryPolicyFenceAndRecover),
		Entry("Wait", runtimev1alpha1.RecoveryPolicyWait),
		Entry("Manual", runtimev1alpha1.RecoveryPolicyManual),
	)

	It("gives a guest its time to stop, and then cuts it off", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		old.stubborn = true
		l.drains(ctx, old, true)
		l.settle(ctx)
		Expect(m.current(ctx).Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
		Expect(m.fences(ctx)).To(BeEmpty())
		l.stopTimeout, l.leader = time.Nanosecond, nil
		moved(ctx, l, m, old, 7)
	})

	It("powers the VM on again when the drain is taken back before its epoch is left", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		old.stubborn = true
		l.drains(ctx, old, true)
		l.settle(ctx)
		l.drains(ctx, old, false)
		l.settle(ctx)
		old.stubborn = false
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(Equal(old))
		Expect(m.fences(ctx)).To(BeEmpty())
	})

	DescribeTable("leaves the VM running while the next execution could not start",
		func(ctx SpecContext, hinder, help func(context.Context, *lab, *labMachine, *labHost)) {
			l := newLab(ctx, cc, 2)
			m := l.deliver(ctx)
			old := l.starts(ctx, m, 6)
			other := l.hosts[0]
			if other == old {
				other = l.hosts[1]
			}
			hinder(ctx, l, m, other)
			l.drains(ctx, old, true)
			l.settle(ctx)
			Expect(l.runs(m, 6)).To(Equal(old))
			help(ctx, l, m, other)
			moved(ctx, l, m, old, 7)
		},
		Entry("no other host takes work",
			func(ctx context.Context, l *lab, _ *labMachine, h *labHost) { l.drains(ctx, h, true) },
			func(ctx context.Context, l *lab, _ *labMachine, h *labHost) { l.drains(ctx, h, false) }),
		Entry("a grant of the assignment is not Ready",
			func(ctx context.Context, _ *lab, m *labMachine, _ *labHost) {
				Expect(writeStatus(ctx, m.delegated, m.broker, m.disk, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Phase = runtimev1alpha1.GrantPhasePending })).To(Succeed())
			},
			func(ctx context.Context, _ *lab, m *labMachine, _ *labHost) { m.accept(ctx, m.disk) }),
	)

	It("moves the Machines of a host one by one", func(ctx SpecContext) {
		l := newLab(ctx, cc, 1)
		for range 3 {
			l.deliver(ctx)
		}
		for _, m := range l.machines {
			l.starts(ctx, m, 6)
		}
		old := l.hosts[0]
		l.addHost(ctx)
		l.drains(ctx, old, true)
		l.until(ctx, "all have moved", func() bool {
			down := 0
			for _, m := range l.machines {
				if l.runs(m, 6) == nil && l.runs(m, 7) == nil {
					down++
				}
			}
			Expect(down).To(BeNumerically("<=", 1), "Machines down at once")
			return !slices.ContainsFunc(l.machines, func(m *labMachine) bool { return l.runs(m, 7) == nil })
		})
	})

	It("cuts the host off by address if it is lost while the VM stops", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		old.stubborn = true
		l.drains(ctx, old, true)
		l.settle(ctx)
		l.lose(ctx, old)
		l.starts(ctx, m, 7)
		Expect(m.fences(ctx)[0].Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
		Expect(m.fences(ctx)[0].Spec.HostAddresses).To(Equal([]string{old.ip}))
	})

	It("goes on after a change of the leader at any write", func(ctx SpecContext) {
		drain := func(dies func(int) bool) int {
			l := newLab(ctx, cc, 2)
			m := l.deliver(ctx)
			old := l.starts(ctx, m, 6)
			l.writes, l.dies = 0, dies
			l.drains(ctx, old, true)
			moved(ctx, l, m, old, 7)
			return l.writes
		}
		Expect(drain(nil)).To(BeNumerically(">", 10))
		everyWrite(drain)
	})
})
