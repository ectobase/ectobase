// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The drain of a host inside a cell, which central has no part in: the VM
// stops, its host lets go of everything, and then the next epoch begins.
var _ = Describe("the drain of a host with delegated Machines", Ordered, ContinueOnFailure, func() {
	var cc *testenv.Cell
	BeforeAll(func() {
		cc = testenv.StartCell()
		cc.GrantAuthority(context.Background())
	})

	// moved: m runs at epoch, the host it left has nothing of it any more, and
	// nothing was cut off.
	moved := func(ctx context.Context, l *lab, m *labMachine, old *labHost, epoch int64) {
		GinkgoHelper()
		Expect(l.starts(ctx, m, epoch)).NotTo(Equal(old))
		l.settle(ctx)
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(m.fencedUpTo).To(BeZero(), "no backend was told to cut anything off")
		Expect(m.assignment(ctx).Status.Execution.Previous.Reason).To(Equal(runtimev1alpha1.ExecutionMigration))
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
			left := map[int64]bool{} // the epochs whose release was written
			l.late = func(_ string, obj client.Object) {
				a, ok := obj.(*runtimev1alpha1.MachineInstance)
				if !ok || a.Name != m.asg.Name || a.Status.Execution == nil || a.Status.Execution.Release == nil {
					return
				}
				if !left[a.Status.Execution.Epoch] {
					left[a.Status.Execution.Epoch] = true
					vm := l.vm(m, a.Status.Execution.Epoch)
					Expect(vm != nil && vm.off).To(BeTrue(), "it stopped first")
				}
			}
			l.drains(ctx, old, true)
			moved(ctx, l, m, old, 7)

			By("the other way round")
			l.drains(ctx, old, false)
			now := l.runs(m, 7)
			l.drains(ctx, now, true)
			moved(ctx, l, m, now, 8)
			Expect(left).To(Equal(map[int64]bool{6: true, 7: true}))
		},
		Entry("FenceAndRecover", runtimev1alpha1.RecoveryPolicyFenceAndRecover),
		Entry("Wait", runtimev1alpha1.RecoveryPolicyWait),
		Entry("Manual", runtimev1alpha1.RecoveryPolicyManual),
	)

	It("waits for a guest that does not stop, says so, and cuts nobody off", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		old.stubborn = true
		l.drains(ctx, old, true)
		l.settle(ctx)
		Expect(m.current(ctx).Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(m.assignment(ctx).Status.Execution.Release).To(BeNil())
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonStopping))
		Expect(c.Message).To(And(ContainSubstring(old.name), ContainSubstring(computev1alpha1.AnnotationRecover+"=5")))
		old.stubborn = false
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

	It("leaves the VM running if no host has room, says so, and tries again", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		l.full, l.leader.NoFitTimeout = true, time.Nanosecond
		l.drains(ctx, old, true)
		l.until(ctx, "it says that there is no place", func() bool { return m.why(ctx) == runtimev1alpha1.ReasonNoPlaceInCell })
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(Equal(old))
		Expect(m.executions(ctx)).To(HaveLen(1), "nothing holds a place between two attempts")
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Message).To(And(ContainSubstring(old.name), ContainSubstring("no host has room")))

		By("there being room")
		l.full, l.leader.RetryDelay = false, time.Nanosecond
		moved(ctx, l, m, old, 7)
		Expect(m.why(ctx)).To(BeEmpty())
	})

	It("holds the place while the VM stops, and gives it up when that goes", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		old.stubborn = true
		l.drains(ctx, old, true)
		l.settle(ctx)
		held := m.reserved(ctx)
		Expect(held).NotTo(BeNil())
		Expect(held.Spec.HostRef).NotTo(BeNil())
		Expect(held.Spec.HostRef.Name).NotTo(Equal(old.name))
		Expect(held.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerComputelet), "held for its host with the binding")
		for _, g := range m.volumeGrants(ctx) {
			Expect(g.Spec.InstanceUID).NotTo(Equal(held.UID), "it has no grant")
		}

		By("the drain ending")
		l.drains(ctx, old, false)
		l.settle(ctx)
		Expect(m.reserved(ctx)).To(BeNil())
		old.stubborn = false
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(Equal(old))
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.8"))
	})

	It("goes elsewhere if the host of the place is lost, before the release and after it", func(ctx SpecContext) {
		l := newLab(ctx, cc, 4)
		l.addHost(ctx) // so that two lost ones are not most
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		old.stubborn = true
		l.drains(ctx, old, true)
		l.settle(ctx)
		on := func(x *runtimev1alpha1.MachineInstance) *labHost {
			return l.hosts[slices.IndexFunc(l.hosts, func(h *labHost) bool { return h.uid == x.Spec.HostRef.UID })]
		}
		first := on(m.reserved(ctx))
		l.leader.RetryDelay = time.Nanosecond
		l.lose(ctx, first)
		l.settle(ctx)
		second := on(m.reserved(ctx))
		Expect(second).NotTo(Equal(first))
		Expect(l.vm(m, 6)).NotTo(BeNil())

		l.late = func(_ string, obj client.Object) {
			if a, ok := obj.(*runtimev1alpha1.MachineInstance); ok && a.Name == m.asg.Name && a.Status.Execution.Release != nil && !second.away {
				l.lose(ctx, second)
			}
		}
		old.stubborn = false
		moved(ctx, l, m, old, 7)
		Expect(l.runs(m, 7)).NotTo(Or(Equal(first), Equal(second)))
	})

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

	// lostOnTheWay: a drained host that is lost before it let go of anything.
	lostOnTheWay := func(ctx context.Context, policy runtimev1alpha1.RecoveryPolicy) (*lab, *labMachine, *labHost) {
		GinkgoHelper()
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx, policyOf(policy))
		old := l.starts(ctx, m, 6)
		l.late = func(_ string, obj client.Object) {
			if a, ok := obj.(*runtimev1alpha1.MachineInstance); ok && a.Name == m.asg.Name && a.Status.Execution.Release != nil {
				old.away = true // before it can let go of anything
			}
		}
		l.drains(ctx, old, true)
		l.until(ctx, "the epoch is left", func() bool { return old.away })
		l.late = nil
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.Epoch).To(BeEquivalentTo(6), "no time ends the wait")
		Expect(m.fences(ctx)).To(BeEmpty())
		l.lose(ctx, old)
		return l, m, old
	}

	It("cuts the host off by address if it is lost before it let go", func(ctx SpecContext) {
		l, m, old := lostOnTheWay(ctx, runtimev1alpha1.RecoveryPolicyFenceAndRecover)
		l.starts(ctx, m, 7)
		Expect(m.fences(ctx)[0].Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
		Expect(m.fences(ctx)[0].Spec.HostAddresses).To(Equal([]string{old.ip}))
		Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
		Expect(m.volumes.Usable("c-disk.9")).To(BeTrue())
	})

	It("waits for the operator with the policy Manual if the host is lost before it let go", func(ctx SpecContext) {
		l, m, old := lostOnTheWay(ctx, runtimev1alpha1.RecoveryPolicyManual)
		l.waitsForTheHost(ctx, m, old, runtimev1alpha1.ReasonAwaitingOperator)
		Expect(m.assignment(ctx).Status.Execution.Epoch).To(BeEquivalentTo(6))

		By("the operator ordering the recovery in central")
		m.recover(ctx)
		l.settle(ctx)
		Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
		Expect(l.runs(m, 7)).To(BeNil(), "the next epoch is another assignment's")
		old.away = false
		l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
		Expect(m.fences(ctx)).To(BeEmpty(), "the Fence is central's")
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
