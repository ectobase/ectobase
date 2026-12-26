// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The cell lifecycle controller on a real cell-apiserver, with everything
// around it played (lifecycle_standins_test.go). Central is away throughout:
// nobody but the broker's stand-in writes a copy, and only where a spec says
// so. Every round checks storage exclusion (lab.check).
var _ = Describe("the cell lifecycle controller (M5 contracts, sections 2 to 6)", Ordered, ContinueOnFailure, func() {
	var cc *testenv.Cell
	BeforeAll(func() {
		cc = testenv.StartCell(testenv.WithFaults())
		cc.Identify(context.Background())
	})

	It("starts the first execution once the delegation is Active and every grant Ready", func(ctx SpecContext) {
		l := newLab(ctx, cc, 1)
		m := l.deliver(ctx)
		notYet := func(why string) {
			GinkgoHelper()
			l.settle(ctx)
			Expect(m.assignment(ctx).Status.Execution).To(BeNil(), why)
			Expect(m.executions(ctx)).To(BeEmpty(), why)
		}
		phase := func(p runtimev1alpha1.GrantPhase) {
			GinkgoHelper()
			Expect(writeStatus(ctx, m.delegated, m.broker, m.disk, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Phase = p })).To(Succeed())
		}
		phase(runtimev1alpha1.GrantPhasePending)
		notYet("the disk's grant is not Ready")

		phase(runtimev1alpha1.GrantPhaseReady)
		h := l.starts(ctx, m, 6)
		l.settle(ctx)
		asg := m.assignment(ctx)
		Expect(asg.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerDelegation))
		want := record(1)
		want.HostRef = &runtimev1alpha1.HostReference{Name: h.name, UID: h.uid, Generation: testenv.GenerationOf(h.uid)}
		Expect(asg.Status.Execution).To(Equal(want))
		Expect(meta.IsStatusConditionTrue(asg.Status.Conditions, runtimev1alpha1.ConditionLocalEpochsAvailable)).To(BeTrue())
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.8"))
		Expect(m.answers).To(BeEmpty(), "no backend refused anything")
	})

	It("starts nothing for a delegation that is not Active", func(ctx SpecContext) {
		l := newLab(ctx, cc, 1)
		m := l.deliver(ctx)
		m.revoke(ctx)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution).To(BeNil())
		Expect(m.assignment(ctx).Finalizers).To(BeEmpty())
	})

	It("moves the Machine off a lost host, and stands by when that returns with the old VM", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		l.lose(ctx, old)
		now := l.starts(ctx, m, 7)
		Expect(now).NotTo(Equal(old))
		l.settle(ctx)

		By("the Fence: the lost host's addresses, which stand while its grants do")
		fences := m.fences(ctx)
		Expect(fences).To(HaveLen(1))
		Expect(fences[0].Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
		Expect(fences[0].Spec.HostAddresses).To(Equal([]string{old.ip}))
		Expect(fences[0].Finalizers).To(ContainElement(lifecycle.FinalizerRelease))
		Expect(m.lifted).To(BeEmpty())

		By("the old VM: it runs on, without its disk")
		Expect(l.runs(m, 6)).To(Equal(old))
		Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
		Expect(m.volumes.Usable("c-disk.9")).To(BeTrue())

		By("the host is back: its VM stops, its grants go, and the Fence is let go")
		old.away = false
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(BeNil())
		Expect(l.runs(m, 7)).To(Equal(now))
		Expect(m.executions(ctx)).To(HaveLen(1))
		Expect(m.volumeGrants(ctx)).To(HaveLen(1))
		Expect(m.networkGrants(ctx)).To(HaveLen(1))
		Expect(m.lifted).To(Equal([]string{"web.e6"}))
		Expect(m.answers).To(BeEmpty(), "every step was in order: no backend had to refuse one")

		By("another loss: exactly that host's addresses")
		l.setLost(ctx, old, metav1.ConditionFalse)
		l.lose(ctx, now)
		l.starts(ctx, m, 8)
		l.settle(ctx)
		fences = m.fences(ctx)
		again := slices.IndexFunc(fences, func(f *runtimev1alpha1.Fence) bool { return f.Spec.Epoch == 7 })
		Expect(again).To(BeNumerically(">=", 0))
		Expect(fences[again].Spec.HostAddresses).To(Equal([]string{now.ip}))
	})

	It("cuts off no address that a healthy host has too", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		for _, h := range l.hosts {
			l.reports(ctx, h, h.ip, labBridge)
		}
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		l.reports(ctx, old, old.ip, labVIP, labBridge)
		By("the host vanishing, and its VIP moving to another before it is declared Lost")
		old.away = true
		next := l.hosts[slices.IndexFunc(l.hosts, func(h *labHost) bool { return h != old })]
		l.reports(ctx, next, next.ip, labVIP, labBridge)
		l.lose(ctx, old)
		l.starts(ctx, m, 7)
		l.settle(ctx)
		Expect(m.fences(ctx)[0].Spec.HostAddresses).To(Equal([]string{old.ip}))
	})

	It("holds a lost host none of whose addresses are known, until an administrator says that it is off", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		old.away = true
		Expect(l.admin.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: old.name}})).To(Succeed())
		l.until(ctx, "the recovery waits for the Fence", func() bool { return m.why(ctx) == runtimev1alpha1.ReasonWaitingForFence })
		l.settle(ctx)
		f := m.fences(ctx)[0]
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
		Expect(f.Spec.HostAddresses).To(BeEmpty(), "nobody can say any more what they were")
		Expect(f.Spec.HostExclusionRequired).To(BeTrue())
		Expect(lifecycle.Complete(f)).To(BeFalse())
		Expect(m.assignment(ctx).Status.Execution.Epoch).To(Equal(int64(6)), "no later epoch gets the volume")
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Message).To(And(ContainSubstring(f.Namespace+"/web.e6"), ContainSubstring("no address of that host"),
			ContainSubstring("annotate that Fence "+runtimev1alpha1.AnnotationHostExclusionConfirmed)))

		f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: "powered off"}
		Expect(l.admin.Update(ctx, f)).To(Succeed())
		l.starts(ctx, m, 7)
	})

	DescribeTable("leaves an epoch whose host lives once that let go, and cuts nobody off",
		func(ctx SpecContext, reason runtimev1alpha1.ExecutionEndReason, lose func(context.Context, *lab, *labMachine)) {
			l := newLab(ctx, cc, 2)
			m := l.deliver(ctx)
			l.starts(ctx, m, 6)
			lose(ctx, l, m)
			l.starts(ctx, m, 7)
			Expect(m.assignment(ctx).Status.Execution.Previous.Reason).To(Equal(reason))
			l.settle(ctx)
			Expect(m.fences(ctx)).To(BeEmpty())
			Expect(m.fencedUpTo).To(BeEmpty(), "no backend was told to cut anything off")
			Expect(m.executions(ctx)).To(HaveLen(1))
			Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.9"))
		},
		Entry("its VM terminated for good", runtimev1alpha1.ExecutionTerminated, func(ctx context.Context, l *lab, m *labMachine) {
			l.asks(ctx, m, runtimev1alpha1.ReasonTerminated)
		}),
		Entry("its computelet found another binding", runtimev1alpha1.ExecutionBindingChanged, func(ctx context.Context, l *lab, m *labMachine) {
			l.asks(ctx, m, runtimev1alpha1.ReasonBindingChanged)
		}),
		Entry("somebody deleted the execution, which is made again and never gets the grants", runtimev1alpha1.ExecutionBindingChanged,
			func(ctx context.Context, _ *lab, m *labMachine) {
				Expect(m.admin.Delete(ctx, m.current(ctx))).To(Succeed())
			}),
		Entry("the volume is bound at that revision to another", runtimev1alpha1.ExecutionBindingChanged, func(ctx context.Context, _ *lab, m *labMachine) {
			Expect(writeStatus(ctx, m.delegated, m.pool, m.volumeGrants(ctx)[0], func(g *runtimev1alpha1.VolumeAttachment) {
				g.Status.Authorization = nil
				meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionAuthorized, Status: metav1.ConditionFalse,
					Reason: runtimev1alpha1.ReasonBindingRevisionConflict})
			})).To(Succeed())
		}),
		Entry("the network is committed to another binding", runtimev1alpha1.ExecutionBindingChanged, func(ctx context.Context, _ *lab, m *labMachine) {
			Expect(writeStatus(ctx, m.delegated, m.evpn, m.networkGrants(ctx)[0], func(g *runtimev1alpha1.NetworkAttachment) {
				meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse,
					Reason: runtimev1alpha1.ReasonConflict})
			})).To(Succeed())
		}),
	)

	It("waits for the host, however long, until it let go of a released epoch", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		l.asks(ctx, m, runtimev1alpha1.ReasonTerminated)
		old.away = true // and not Lost: it may be back any time
		l.settle(ctx)
		e := m.assignment(ctx).Status.Execution
		Expect(e.Epoch).To(Equal(int64(6)))
		Expect(e.Release.Reason).To(Equal(runtimev1alpha1.ExecutionTerminated))
		Expect(m.fences(ctx)).To(BeEmpty())
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonReleasing))
		Expect(c.Message).To(And(ContainSubstring(old.name), ContainSubstring("volume web-disk"), ContainSubstring(computev1alpha1.AnnotationRecover+"=5")))
		old.away = false
		l.starts(ctx, m, 7)
		l.settle(ctx)
		Expect(m.why(ctx)).To(BeEmpty())
	})

	// That a Host is deleted says that the host does not come back under that name,
	// not that its VM is off the network (M5 contracts, 13.17).
	Describe("a released epoch whose Host is deleted before the host let go of the interface", func() {
		// away has the epoch 6 of a Machine without a disk released, while the host of its
		// VM is away and does not let go.
		away := func(ctx context.Context) (*lab, *labMachine, *labHost) {
			GinkgoHelper()
			l := newLab(ctx, cc, 3)
			m := l.deliver(ctx, func(i *runtimev1alpha1.MachineInstance) { i.Spec.Volumes = nil })
			old := l.starts(ctx, m, 6)
			// The guest is powered off and on again: that starts it anew.
			m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) { s.Power = runtimev1alpha1.PowerOff })
			old.vms[m.current(ctx).UID].dead = true
			l.until(ctx, "the VM is terminated", func() bool {
				return m.executions(ctx)[0].Status.State == runtimev1alpha1.InstanceStateTerminated
			})
			old.away = true
			m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) { s.Power = runtimev1alpha1.PowerOn })
			l.settle(ctx)
			Expect(m.assignment(ctx).Status.Execution.Release).NotTo(BeNil())
			Expect(m.networkGrants(ctx)).To(HaveLen(1))
			return l, m, old
		}
		deletes := func(ctx context.Context, l *lab, h *labHost) {
			GinkgoHelper()
			Expect(l.admin.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.name}})).To(Succeed())
			l.watched = h.name
		}
		// released is away, and the Host is deleted.
		released := func(ctx context.Context) (*lab, *labMachine) {
			GinkgoHelper()
			l, m, old := away(ctx)
			deletes(ctx, l, old)
			return l, m
		}

		It("is cut off before the next epoch starts", func(ctx SpecContext) {
			l, m := released(ctx)
			l.until(ctx, "the next epoch", func() bool { return m.assignment(ctx).Status.Execution.Epoch == 7 })
			Expect(m.fences(ctx)).To(HaveLen(1))
			Expect(lifecycle.Complete(m.fences(ctx)[0])).To(BeTrue())
			l.settle(ctx)
			Expect(m.executions(ctx)).To(HaveLen(1), "nothing holds the first epoch any more")
			Expect(m.networkGrants(ctx)).To(HaveLen(1))
		})

		// The brake protects what may still run on a lost host. To delete its Host is the
		// way out that the assignment names (celllifecycle.BrakeEnds).
		It("waits while more than half of the hosts are Lost, and is cut off once its Host is deleted", func(ctx SpecContext) {
			l, m, old := away(ctx)
			for _, h := range l.hosts {
				l.lose(ctx, h)
			}
			l.settle(ctx)
			Expect(m.assignment(ctx).Status.Execution.Epoch).To(Equal(int64(6)))
			c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
			Expect(c).NotTo(BeNil())
			Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostsLost))
			Expect(c.Message).To(And(ContainSubstring("delete their Host objects"), ContainSubstring(computev1alpha1.AnnotationReschedule)))
			Expect(m.fences(ctx)).To(BeEmpty())
			Expect(m.networkGrants(ctx)).To(HaveLen(1))

			By("a cell admin deleting the Host, while the others are Lost still")
			deletes(ctx, l, old)
			l.until(ctx, "the next epoch", func() bool { return m.assignment(ctx).Status.Execution.Epoch == 7 })
			Expect(m.fences(ctx)).To(HaveLen(1))
			Expect(lifecycle.Complete(m.fences(ctx)[0])).To(BeTrue())
			l.settle(ctx)
			Expect(m.executions(ctx)).To(HaveLen(1), "nothing holds the first epoch any more")
			Expect(m.current(ctx).Spec.HostRef).To(BeNil(), "no host is left to run it")
		})

		It("is cut off when the Machine is deleted, and goes", func(ctx SpecContext) {
			l, m := released(ctx)
			m.revoke(ctx)
			Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
			cut := false
			l.until(ctx, "the copy is gone", func() bool {
				cut = cut || slices.ContainsFunc(m.fences(ctx), lifecycle.Complete)
				return m.assignment(ctx) == nil
			})
			Expect(cut).To(BeTrue(), "the interface went without a Fence")
		})

		It("stays held if the network cannot cut the host off when the Machine is deleted, until the operator had central cut it off", func(ctx SpecContext) {
			l, m := released(ctx)
			l.declares(ctx, runtimev1alpha1.ExclusionNotProvided, metav1.ConditionTrue)
			m.revoke(ctx)
			l.settle(ctx)
			Expect(m.why(ctx)).To(Equal(runtimev1alpha1.ReasonHostFencingUnavailable))
			Expect(m.fences(ctx)).To(BeEmpty())
			g := m.networkGrants(ctx)
			Expect(g).To(HaveLen(1))
			Expect(g[0].Finalizers).To(ContainElements(runtimev1alpha1.FinalizerComputelet, runtimev1alpha1.FinalizerNetworkProvider))
			Expect(m.executions(ctx)).To(HaveLen(1))

			By("a host registering again under the name, which has nothing of the old one's")
			old := l.hosts[slices.IndexFunc(l.hosts, func(h *labHost) bool { return h.name == l.watched })]
			before := old.uid
			l.register(ctx, old)
			Expect(old.uid).NotTo(Equal(before))
			seesNothing := func() {
				GinkgoHelper()
				own := []client.ListOption{client.InNamespace(m.asg.Namespace), client.MatchingLabels{runtimev1alpha1.LabelHost: old.name}}
				nets, insts := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.MachineInstanceList{}
				Expect(old.c.List(ctx, nets, own...)).To(Succeed())
				Expect(old.c.List(ctx, insts, own...)).To(Succeed())
				Expect(nets.Items).To(BeEmpty())
				Expect(insts.Items).To(BeEmpty())
				Expect(old.c.Patch(ctx, g[0].DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))).To(Satisfy(apierrors.IsNotFound))
			}
			seesNothing()
			l.settle(ctx)
			Expect(m.networkGrants(ctx)).To(HaveLen(1))
			Expect(m.networkGrants(ctx)[0].Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))

			By("the operator ordering the recovery in central")
			m.recover(ctx)
			l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
			Expect(m.networkGrants(ctx)).To(BeEmpty())
			seesNothing()
		})
	})

	It("moves every Machine when several hosts are lost at once", func(ctx SpecContext) {
		l := newLab(ctx, cc, 5)
		for range 5 {
			l.deliver(ctx)
		}
		for _, m := range l.machines {
			l.starts(ctx, m, 6)
		}
		lost := l.hosts[:2]
		for _, h := range lost {
			l.lose(ctx, h)
		}
		moved := 0
		l.settle(ctx)
		for _, m := range l.machines {
			at := l.runs(m, 7)
			if at == nil {
				Expect(lost).NotTo(ContainElement(l.runs(m, 6)))
				continue
			}
			moved++
			Expect(lost).NotTo(ContainElement(at))
		}
		Expect(moved).To(Equal(2), "one per lost host")
	})

	It("starts no recovery while more than half of the hosts are Lost, and goes on by itself", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		var other *labHost
		for _, h := range l.hosts {
			if h != old {
				other = h
			}
		}
		l.lose(ctx, old)
		l.lose(ctx, other)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.FenceReason).To(BeEmpty())
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(m.why(ctx)).To(Equal(runtimev1alpha1.ReasonHostsLost))

		By("a host coming back")
		other.away = false
		l.setLost(ctx, other, metav1.ConditionFalse)
		l.starts(ctx, m, 7)
		l.settle(ctx)
		Expect(m.why(ctx)).To(BeEmpty())
	})

	It("has a host that is back drop the one VM that was recovered, and keep the others", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		var ms []*labMachine
		var old *labHost
		for old == nil {
			l.deliver(ctx)
			on := map[*labHost][]*labMachine{}
			for _, m := range l.machines {
				h := l.starts(ctx, m, 6)
				if on[h] = append(on[h], m); len(on[h]) == 2 {
					old, ms = h, on[h]
				}
			}
		}
		// The brake holds for the second one, as if an operator had one recovered alone.
		cut, stays := ms[0], ms[1]
		l.lose(ctx, old)
		all := l.machines
		l.machines = []*labMachine{cut}
		l.until(ctx, "the first one is closed", func() bool {
			return cut.assignment(ctx).Status.Execution.FenceReason == runtimev1alpha1.FenceReasonHostLost
		})
		brake := l.leader.Brake
		l.leader.Brake = func(context.Context) (string, error) { return "held for this spec", nil }
		l.machines = all
		l.starts(ctx, cut, 7)
		l.settle(ctx)
		Expect(l.runs(cut, 6)).To(Equal(old), "nobody can stop it there yet")
		Expect(stays.why(ctx)).To(Equal(runtimev1alpha1.ReasonHostsLost))
		Expect(stays.fences(ctx)).To(BeEmpty())

		By("the host coming back")
		was := l.vm(stays, 6)
		old.away = false
		l.setLost(ctx, old, metav1.ConditionFalse)
		l.leader.Brake = brake
		l.settle(ctx)
		Expect(l.runs(cut, 6)).To(BeNil())
		Expect(l.runs(stays, 6)).To(Equal(old))
		Expect(l.vm(stays, 6)).To(BeIdenticalTo(was), "it never stopped")
		Expect(stays.assignment(ctx).Status.Execution.Epoch).To(Equal(int64(6)))
		Expect(stays.why(ctx)).To(BeEmpty())
	})

	It("waits for a lost host that the network cannot cut off, and goes on there when it is back", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		l.declares(ctx, runtimev1alpha1.ExclusionNotProvided, metav1.ConditionTrue)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		l.lose(ctx, old)
		l.settle(ctx)
		e := m.assignment(ctx).Status.Execution
		Expect(e.Epoch).To(Equal(int64(6)))
		Expect(e.FenceReason).To(BeEmpty())
		Expect(m.why(ctx)).To(Equal(runtimev1alpha1.ReasonHostFencingUnavailable))
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(l.runs(m, 6)).To(Equal(old))

		old.away = false
		l.setLost(ctx, old, metav1.ConditionFalse)
		l.settle(ctx)
		Expect(m.why(ctx)).To(BeEmpty())
		Expect(l.runs(m, 6)).To(Equal(old))
	})

	It("recovers a Machine whose network can cut off a lost host, also while nobody hears of that provider", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		l.declares(ctx, runtimev1alpha1.ExclusionProvided, metav1.ConditionUnknown)
		m.away[evpn] = true
		l.lose(ctx, old)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.FenceReason).To(Equal(runtimev1alpha1.FenceReasonHostLost), "its last word counts")
		Expect(m.why(ctx)).To(Equal(runtimev1alpha1.ReasonWaitingForFence))
		m.away[evpn] = false
		Expect(l.starts(ctx, m, 7)).NotTo(Equal(old))
	})

	Describe("in a cell without room", func() {
		// gaveBack: m was given back at epoch, and is not started again when there is room.
		// Of that epoch only the grants are left, which their providers released: the cell keeps
		// them as the proof of it until central ends the range.
		// What a lost host still holds of an earlier epoch waits for that host.
		gaveBack := func(ctx context.Context, l *lab, m *labMachine, epoch int64) {
			GinkgoHelper()
			l.until(ctx, "the cell gives the Machine back", func() bool {
				e := m.assignment(ctx).Status.Execution
				return e != nil && e.GivenBack()
			})
			l.settle(ctx)
			l.noRoom = false
			l.settle(ctx)
			Expect(m.assignment(ctx).Status.Execution.Epoch).To(Equal(epoch))
			for _, x := range m.executions(ctx) {
				Expect(x.Spec.Epoch).To(BeNumerically("<", epoch))
				Expect(x.DeletionTimestamp.IsZero()).To(BeFalse())
			}
			var grants []client.Object
			for _, g := range m.volumeGrants(ctx) {
				grants = append(grants, g)
			}
			for _, g := range m.networkGrants(ctx) {
				grants = append(grants, g)
			}
			for _, g := range grants {
				if g.GetLabels()[runtimev1alpha1.LabelEpoch] == strconv.FormatInt(epoch, 10) {
					Expect(g.GetFinalizers()).To(ConsistOf(runtimev1alpha1.FinalizerDelegation), "%s%s", g.GetName(), l.dump(ctx))
				}
				Expect(g.GetDeletionTimestamp().IsZero()).To(BeFalse())
			}
			Expect(m.why(ctx)).To(Equal(runtimev1alpha1.ReasonReleasing))
		}
		// ends has central end the range, without a Fence. Nothing of the Machine is left then.
		ends := func(ctx context.Context, l *lab, m *labMachine) {
			GinkgoHelper()
			m.revoke(ctx)
			Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
			l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
			Expect(m.volumeGrants(ctx)).To(BeEmpty())
			Expect(m.networkGrants(ctx)).To(BeEmpty())
		}

		It("gives a Machine back that never started, and cuts nobody off", func(ctx SpecContext) {
			l := newLab(ctx, cc, 2)
			l.noRoom = true
			m := l.deliver(ctx)
			gaveBack(ctx, l, m, 6)
			Expect(m.executions(ctx)).To(BeEmpty())
			ends(ctx, l, m)
			Expect(m.fences(ctx)).To(BeEmpty())
		})

		It("gives a Machine back once its lost host is cut off, and not before", func(ctx SpecContext) {
			l := newLab(ctx, cc, 3)
			m := l.deliver(ctx)
			old := l.starts(ctx, m, 6)
			l.noRoom = true
			m.away[ssd] = true
			l.lose(ctx, old)
			l.settle(ctx)
			Expect(m.assignment(ctx).Status.Execution.Epoch).To(Equal(int64(6)))
			Expect(m.assignment(ctx).Status.Execution.Release).To(BeNil())
			m.away[ssd] = false
			gaveBack(ctx, l, m, 7)
			Expect(m.fences(ctx)).To(HaveLen(1), "its lost host's")
			Expect(lifecycle.Complete(m.fences(ctx)[0])).To(BeTrue())

			By("the lost host coming back: it lets go of its run, and nothing is left in the cell")
			Expect(m.executions(ctx)).To(HaveLen(1))
			Expect(m.executions(ctx)[0].Spec.Epoch).To(Equal(int64(6)))
			old.away = false
			l.setLost(ctx, old, metav1.ConditionFalse)
			l.settle(ctx)
			Expect(m.executions(ctx)).To(BeEmpty())
			ends(ctx, l, m)
		})

		It("gives a Machine back that its host refused after the record named that host", func(ctx SpecContext) {
			l := newLab(ctx, cc, 2)
			l.refuses = true
			m := l.deliver(ctx)
			h := l.refused(ctx, m)
			l.noRoom, l.refuses = true, false
			gaveBack(ctx, l, m, 6)
			Expect(m.assignment(ctx).Status.Execution.HostRef).To(HaveField("UID", h.uid))
			Expect(m.executions(ctx)).To(BeEmpty())
			ends(ctx, l, m)
			Expect(m.fences(ctx)).To(BeEmpty())
		})

		It("cuts a Machine off that it gave back, if the host that refused it is lost before the provider let go", func(ctx SpecContext) {
			l := newLab(ctx, cc, 2)
			l.refuses = true
			m := l.deliver(ctx)
			h := l.refused(ctx, m)
			l.noRoom, l.refuses = true, false
			m.away[ssd] = true
			l.until(ctx, "the cell gives the Machine back", func() bool { return m.assignment(ctx).Status.Execution.GivenBack() })
			l.lose(ctx, h)
			l.settle(ctx)
			e := m.assignment(ctx).Status.Execution
			Expect(e.Epoch).To(Equal(int64(6)))
			Expect(e.FenceReason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			Expect(m.why(ctx)).To(Equal(runtimev1alpha1.ReasonWaitingForFence))
			m.away[ssd] = false
			gaveBack(ctx, l, m, 6)
			Expect(m.fences(ctx)).To(HaveLen(1))
			Expect(lifecycle.Complete(m.fences(ctx)[0])).To(BeTrue())
			ends(ctx, l, m)
		})
	})

	It("waits for every enforcer, and says for which", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		m.away[ssd] = true
		l.lose(ctx, old)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.Epoch).To(Equal(int64(6)))
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonWaitingForFence))
		Expect(c.Message).To(And(ContainSubstring(ssd), Not(ContainSubstring(evpn))))

		By("the host coming back meanwhile, and letting go, as the Fence is still open: the epoch stays over")
		Expect(l.runs(m, 6)).To(Equal(old))
		old.away = false
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(BeNil())
		Expect(m.executions(ctx)).To(BeEmpty())
		Expect(m.assignment(ctx).Status.Execution.Epoch).To(Equal(int64(6)))
		l.setLost(ctx, old, metav1.ConditionFalse)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.FenceReason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
		m.away[ssd] = false
		l.starts(ctx, m, 7)
		l.settle(ctx)
		Expect(m.why(ctx)).To(BeEmpty())
	})

	It("does not bring a Machine back without a disk it had", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		phase := func(p runtimev1alpha1.GrantPhase) {
			GinkgoHelper()
			Expect(writeStatus(ctx, m.delegated, m.broker, m.disk, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Phase = p })).To(Succeed())
		}
		phase(runtimev1alpha1.GrantPhasePending)
		l.lose(ctx, old)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.Epoch).To(Equal(int64(6)))
		Expect(m.why(ctx)).To(Equal(runtimev1alpha1.ReasonWaitingForGrants))
		phase(runtimev1alpha1.GrantPhaseReady)
		l.starts(ctx, m, 7)
	})

	// scenario is a whole life: a start, a lost host, a VM that terminates, a
	// host that returns, and the end.
	scenario := func(ctx context.Context, l *lab, m *labMachine) {
		GinkgoHelper()
		old := l.starts(ctx, m, 6)
		l.lose(ctx, old)
		l.starts(ctx, m, 7)
		old.away = false
		l.asks(ctx, m, runtimev1alpha1.ReasonTerminated)
		l.starts(ctx, m, 8)
		l.settle(ctx)
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.10"))
		Expect(m.standing).To(BeEmpty())
		m.revoke(ctx)
		Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
		l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
		l.settle(ctx)
		Expect(m.executions(ctx)).To(BeEmpty())
		Expect(m.volumeGrants(ctx)).To(BeEmpty())
		Expect(m.networkGrants(ctx)).To(BeEmpty())
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(m.volumes.AttachmentIDs()).To(BeEmpty())
		Expect(m.standing).To(BeEmpty())
		Expect(m.answers).To(BeEmpty(), "no backend had to refuse a step")
	}

	It("goes on after a change of the leader at any write", func(ctx SpecContext) {
		run := func(dies func(write int) bool) int {
			l := newLab(ctx, cc, 3)
			l.dies = dies
			scenario(ctx, l, l.deliver(ctx))
			return l.writes
		}
		Expect(run(nil)).To(BeNumerically(">", 30), "the writes of the scenario")
		everyWrite(run)
	})

	// A create that a leader sent, and that the cell admitted, may commit after
	// its successor went on, even after everything it belongs to is gone.
	DescribeTable("clears away what a deposed leader created too late",
		func(ctx SpecContext, held string, before, meanwhile func(context.Context, *lab, *labMachine), epoch int64) {
			l := newLab(ctx, cc, 3)
			m := l.deliver(ctx)
			before(ctx, l, m)
			if l.leader == nil {
				l.elect(ctx)
			}
			pause := cc.ArmPause(held)
			old := l.leader
			var done chan error
			for range 30 {
				done = make(chan error, 1)
				go func() {
					_, err := old.Reconcile(ctx, m.request())
					done <- err
				}()
				Eventually(func() bool { return pause.Paused() || len(done) > 0 }).Should(BeTrue())
				if pause.Paused() {
					break
				}
				Expect(<-done).To(Succeed())
				l.others(ctx, m)
			}
			Expect(pause.Paused()).To(BeTrue(), "the leader never created %s", held)

			l.leader = nil // a successor, which knows nothing of it
			meanwhile(ctx, l, m)
			l.settle(ctx)
			pause.Release()
			Eventually(done).Should(Receive())
			l.settle(ctx)

			grants := 0
			if epoch > 0 {
				grants = 1
				Expect(m.executions(ctx)).To(HaveLen(1))
				Expect(m.executions(ctx)[0].Spec.Epoch).To(Equal(epoch))
				Expect(m.volumes.AttachmentIDs()).To(ConsistOf(fmt.Sprintf("c-disk.%d", epoch+2)))
				Expect(m.volumes.Usable(fmt.Sprintf("c-disk.%d", epoch+2))).To(BeTrue())
			} else {
				Expect(m.assignment(ctx)).To(BeNil())
				Expect(m.executions(ctx)).To(BeEmpty())
				Expect(m.fences(ctx)).To(BeEmpty())
				Expect(m.volumes.AttachmentIDs()).To(BeEmpty())
			}
			Expect(m.volumeGrants(ctx)).To(HaveLen(grants))
			Expect(m.networkGrants(ctx)).To(HaveLen(grants))
		},
		Entry("a grant, once the next epoch runs", "volumeattachments/web.e6.disk", nothing, terminates, int64(7)),
		Entry("an execution, once the next epoch runs", "machineinstances/web.e6", nothing, terminates, int64(7)),
		Entry("a grant, once the assignment is gone", "volumeattachments/web.e6.disk", nothing, ends, int64(0)),
		Entry("an execution, once the assignment is gone", "machineinstances/web.e6", nothing, ends, int64(0)),
		Entry("a Fence, once the epoch after the next runs", "fences/web.e6", losesItsHost, func(ctx context.Context, l *lab, m *labMachine) {
			l.starts(ctx, m, 7)
			hostsReturn(l)
			terminatesAt(ctx, l, m, 7)
		}, int64(8)),
		Entry("a Fence, once the assignment is gone", "fences/web.e6", losesItsHost, func(ctx context.Context, l *lab, m *labMachine) {
			hostsReturn(l)
			ends(ctx, l, m)
		}, int64(0)),
	)

	// The same with the controller manager as it runs, and the real scheduler
	// and computelets. The network library is still played.
	It("runs in the cell controller manager, beside the real scheduler and computelets", func(ctx SpecContext) {
		l, m, hosts, comesTo := realCell(ctx, nil)
		runsAt := func(epoch int64) (at, other *executionHost) {
			GinkgoHelper()
			var x *runtimev1alpha1.MachineInstance
			comesTo(fmt.Sprintf("it runs at epoch %d", epoch), func() bool {
				x = m.current(ctx)
				return x != nil && x.Spec.Epoch == epoch && meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionReady)
			})
			at, other = hosts[0], hosts[1]
			if x.Spec.HostRef.Name != at.name {
				at, other = other, at
			}
			Expect(at.machines(ctx)).To(ContainElement(string(x.UID)))
			return at, other
		}

		draining := func(h *executionHost, drain bool) {
			GinkgoHelper()
			obj := &runtimev1alpha1.Host{}
			Expect(l.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
			was := obj.DeepCopy()
			obj.Spec.Drain = drain
			Expect(l.admin.Patch(ctx, obj, client.MergeFrom(was))).To(Succeed())
		}

		first, second := runsAt(6)
		By("an operator draining its host")
		draining(first, true)
		old, other := runsAt(7)
		Expect(old).To(Equal(second))
		Expect(m.fences(ctx)).To(BeEmpty(), "a drain cuts nobody off")
		Expect(m.assignment(ctx).Status.Execution.Previous.Reason).To(Equal(runtimev1alpha1.ExecutionMigration))
		comesTo("the host is drained", func() bool {
			obj := &runtimev1alpha1.Host{}
			Expect(l.admin.Get(ctx, client.ObjectKey{Name: first.name}, obj)).To(Succeed())
			return meta.IsStatusConditionTrue(obj.Status.Conditions, runtimev1alpha1.ConditionDrained)
		})
		Expect(first.machines(ctx)).To(BeEmpty())
		draining(first, false)

		By("the other host dying")
		old.Kill()
		now, _ := runsAt(8)
		Expect(now).To(Equal(other))
		Expect(old.machines(ctx)).To(HaveLen(1), "nobody could stop the VM")
		Expect(m.volumes.Usable("c-disk.9")).To(BeFalse())
		Expect(m.volumes.Usable("c-disk.10")).To(BeTrue())
		lost := m.fences(ctx)[slices.IndexFunc(m.fences(ctx), func(f *runtimev1alpha1.Fence) bool { return f.Spec.Epoch == 7 })]
		Expect(lost.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
		Expect(lost.Spec.HostAddresses).To(Equal(old.opts.StorageAddresses))

		By("the host coming back, with the VM on it")
		old.run()
		comesTo("the old execution is gone", func() bool { return len(m.executions(ctx)) == 1 && len(m.standing) == 0 })
		Expect(old.machines(ctx)).To(BeEmpty())
		Expect(now.machines(ctx)).To(HaveLen(1))

		By("the assignment ending")
		m.revoke(ctx)
		Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
		comesTo("the copy is gone", func() bool { return m.assignment(ctx) == nil })
		Expect(now.machines(ctx)).To(BeEmpty())
		Expect(m.volumes.AttachmentIDs()).To(BeEmpty())
	})

	// The one way to a second binding of an execution: its host has no room for it.
	DescribeTable("binds an execution anew once its host let go, and shows the next host nothing of the first one's", func(ctx SpecContext, hook func(*labMachine, *executionHost, func() error)) {
		var mu sync.Mutex
		var full string // the host that refused the machine
		l, m, hosts, comesTo := realCell(ctx, func(m *labMachine, hosts []*executionHost) {
			for _, h := range hosts {
				hook(m, h, func() error {
					mu.Lock()
					defer mu.Unlock()
					if full == "" {
						full = h.name
					}
					if full == h.name {
						return eristatus.InsufficientCapacity("no room on %s", h.name)
					}
					return nil
				})
			}
		})
		admin, err := client.NewWithWatch(l.c.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		w, err := admin.Watch(ctx, &runtimev1alpha1.VolumeAttachmentList{}, client.InNamespace(m.ns))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(w.Stop)
		var versions []*runtimev1alpha1.VolumeAttachment
		go func() {
			for e := range w.ResultChan() {
				if g, ok := e.Object.(*runtimev1alpha1.VolumeAttachment); ok {
					mu.Lock()
					versions = append(versions, g)
					mu.Unlock()
				}
			}
		}()

		var x *runtimev1alpha1.MachineInstance
		comesTo("it runs at epoch 6", func() bool {
			x = m.current(ctx)
			return x != nil && meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionReady)
		})
		first, second := hosts[0], hosts[1]
		if full != first.name {
			first, second = second, first
		}
		Expect(full).To(Equal(first.name))
		Expect(x.Spec.Epoch).To(BeEquivalentTo(6), "the same execution")
		Expect(x.Spec.HostRef).To(HaveValue(Equal(second.ref)))
		Expect(first.machines(ctx)).To(BeEmpty())
		Expect(second.machines(ctx)).To(ConsistOf(string(x.UID)))
		Expect(first.volumes.AttachmentIDs()).To(BeEmpty())
		Expect(first.Calls()).To(ContainElements("Stage c-disk.8", "Unstage c-disk.8"))
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(m.answers).To(BeEmpty(), "the backend had the first host's word when it was asked for the second")

		By("every version of the disk's grant: what a host may read is what carries its label")
		now := m.volumeGrants(ctx)
		Expect(now).To(HaveLen(1))
		var seen []*runtimev1alpha1.VolumeAttachment
		Eventually(func(g Gomega) {
			mu.Lock()
			defer mu.Unlock()
			seen = slices.Clone(versions)
			g.Expect(seen).To(ContainElement(HaveField("ResourceVersion", now[0].ResourceVersion)))
		}).WithTimeout(10 * time.Second).Should(Succeed())
		const none = ""
		var steps []string
		step := func(s string) {
			if len(steps) == 0 || steps[len(steps)-1] != s {
				steps = append(steps, s)
			}
		}
		of := map[runtimev1alpha1.HostReference]string{first.ref: "A", second.ref: "B"}
		credentials := map[string]string{}
		for _, g := range seen {
			if g.Spec.InstanceUID != x.UID {
				continue
			}
			label, held, bound, authorized := none, none, none, none
			for ref, h := range of {
				if g.Labels[runtimev1alpha1.LabelHost] == ref.Name {
					Expect(g.Annotations[runtimev1alpha1.AnnotationHostUID]).To(Equal(string(ref.UID)))
					label = h
				}
				if binding.HeldFor(g, ref) {
					held = h
				}
			}
			if b := g.Status.HostBinding; b != nil {
				bound = of[b.HostRef]
			}
			if a := g.Status.Authorization; a != nil {
				authorized = of[a.HostRef]
				Expect(a.Credential).NotTo(BeEmpty())
				if had, ok := credentials[authorized]; ok {
					Expect(string(a.Credential)).To(Equal(had))
				}
				credentials[authorized] = string(a.Credential)
				Expect(label).To(BeElementOf(none, authorized), "a host may read another one's credential")
			}
			step(fmt.Sprintf("label=%s held=%s bound=%s authorized=%s", label, held, bound, authorized))
		}
		Expect(credentials).To(HaveLen(2))
		Expect(credentials["A"]).NotTo(Equal(credentials["B"]))
		GinkgoWriter.Println(strings.Join(steps, "\n"))
		// The scheduler's label and the cell's end of the authorization go their own
		// ways once A let go; whatever is between is checked above.
		Expect(steps).To(ContainElements(
			"label= held= bound= authorized=",
			"label=A held=A bound= authorized=",
			"label=A held=A bound=A authorized=",
			"label=A held=A bound=A authorized=A",
			"label= held= bound=A authorized=",
			"label=B held=B bound=A authorized=",
			"label=B held=B bound=B authorized=",
			"label=B held=B bound=B authorized=B",
		))
		Expect(steps[len(steps)-4:]).To(Equal([]string{
			"label= held= bound=A authorized=",
			"label=B held=B bound=A authorized=",
			"label=B held=B bound=B authorized=",
			"label=B held=B bound=B authorized=B",
		}))
	},
		Entry("its runtime refuses the machine", func(_ *labMachine, h *executionHost, refuse func() error) {
			h.rt.SetCreateHook(func(*machinev1alpha1.MachineRef) error { return refuse() })
		}),
		Entry("its volume plugin refuses the disk", func(m *labMachine, h *executionHost, refuse func() error) {
			h.volumes.CheckCredential = func(id string, credential []byte) error {
				if err := m.volumes.CheckCredential(id, credential); err != nil {
					return err
				}
				return refuse()
			}
		}),
	)

	// The execution is created again at an epoch that ran, and the backend
	// knows the first one's binding.
	It("leaves an epoch that a cell restored from a backup runs a second time", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		l.wordless = true // the first host is forgotten, and nobody asks it
		m := l.deliver(ctx)
		snapshot := cc.SnapshotEtcd(ctx)
		l.starts(ctx, m, 6)
		cc.RestoreEtcd(ctx, snapshot)
		l.leader = nil
		Expect(m.assignment(ctx).Status.Execution).To(BeNil())
		l.starts(ctx, m, 7)
		Expect(m.assignment(ctx).Status.Execution.Previous.Reason).To(Equal(runtimev1alpha1.ExecutionBindingChanged))
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(m.answers).To(HaveKey(eristatus.ReasonBindingRevisionConflict))
		Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
		Expect(m.volumes.Usable("c-disk.9")).To(BeTrue())
	})

	// The pool says that it cut an epoch off, and did not. Its backend then
	// refuses the next epoch, which is what keeps the volume at one writer. An
	// epoch later the cell would meet the same holder.
	It("waits at its epoch while the backend still has the holder before it, and goes on by itself", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		m.forgetful = true
		l.lose(ctx, old)
		l.until(ctx, "the backend refuses the next epoch", func() bool { return m.answers[eristatus.ReasonInUse] > 0 })
		for range 5 {
			l.round(ctx)
		}
		e := m.assignment(ctx).Status.Execution
		Expect(e.Epoch).To(Equal(int64(7)))
		Expect(e.Release).To(BeNil())
		Expect(e.FenceReason).To(BeEmpty())
		Expect(l.runs(m, 7)).To(BeNil())
		Expect(m.volumes.Usable("c-disk.8")).To(BeTrue(), "the backend was never told")
		Expect(m.volumes.Usable("c-disk.9")).To(BeFalse())
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonInUse))
		Expect(c.Message).To(And(ContainSubstring("web-disk"), ContainSubstring("c-disk.8"), ContainSubstring(computev1alpha1.AnnotationRecover+"=5")))

		By("the backend being told after all, and nothing changing in the cell but its next answer")
		_, err := m.volumes.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: "v1", UpToEpoch: 8, Reason: string(runtimev1alpha1.FenceReasonHostLost),
			HostAddresses: []string{old.ip}, Delegation: delegationRef(types.UID(m.central))})
		Expect(err).NotTo(HaveOccurred())
		m.forgetful = false
		l.starts(ctx, m, 7)
		l.settle(ctx)
		Expect(m.why(ctx)).To(BeEmpty())
		Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
		Expect(m.volumes.Usable("c-disk.9")).To(BeTrue())
	})

	It("releases the epochs that a cell restored from a backup forgot, and takes the next one", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		l.wordless = true // the hosts of the epochs before are forgotten, and nobody asks them
		m := l.deliver(ctx)
		l.full = true
		l.until(ctx, "the first execution, which waits for a host", func() bool { return len(m.volumeGrants(ctx)) == 1 })
		snapshot := cc.SnapshotEtcd(ctx)
		l.full = false
		old := l.starts(ctx, m, 6)
		l.lose(ctx, old)
		l.starts(ctx, m, 7)
		l.settle(ctx)

		By("the restore: the cell is back before the first bind, and its epochs 6 and 7 are used")
		cc.RestoreEtcd(ctx, snapshot)
		clear(m.standing) // every process of the cell starts anew
		for _, h := range l.hosts {
			h.away = h == old
		}
		l.leader = nil
		l.lose(ctx, old)
		l.until(ctx, "an execution at an epoch the backends never had", func() bool { return l.runs(m, 8) != nil })
		l.settle(ctx)
		Expect(m.volumes.AttachmentIDs()).To(ContainElement("c-disk.10"))
		Expect(m.volumes.Usable("c-disk.10")).To(BeTrue())
		Expect(m.volumes.Usable("c-disk.9")).To(BeFalse())
		Expect(m.answers).NotTo(BeEmpty())
		Expect(m.fences(ctx)).To(BeEmpty(), "the cell cuts nobody off because a backend refuses it")
	})

	// A backend that ends no holder without the word of its host, and a host that
	// the restored cell never bound: only the operator knows what became of it.
	It("waits for the host that a cell restored from a backup forgot, and ends once the operator recovers the Machine", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		l.full = true
		l.until(ctx, "the first execution, which waits for a host", func() bool { return len(m.volumeGrants(ctx)) == 1 })
		snapshot := cc.SnapshotEtcd(ctx)
		l.full = false
		old := l.starts(ctx, m, 6)
		l.settle(ctx)

		By("the restore: the cell is back before the bind, and takes another host")
		cc.RestoreEtcd(ctx, snapshot)
		l.leader = nil
		old.away = true
		l.until(ctx, "the epoch is released", func() bool { return m.why(ctx) == runtimev1alpha1.ReasonReleasing })
		old.away = false
		l.settle(ctx)
		e := m.assignment(ctx).Status.Execution
		Expect(e.Epoch).To(Equal(int64(6)))
		Expect(e.Release.Reason).To(Equal(runtimev1alpha1.ExecutionBindingChanged))
		Expect(m.answers).To(And(HaveKey(eristatus.ReasonBindingRevisionConflict), HaveKey(eristatus.ReasonReleaseRequired)))
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.8"))
		Expect(m.volumes.Usable("c-disk.8")).To(BeTrue(), "the backend has no word of its host")
		Expect(m.volumes.Authorization("c-disk.8").GetHost().GetName()).To(Equal(old.name))
		Expect(m.fences(ctx)).To(BeEmpty())
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonReleasing))
		Expect(c.Message).To(And(ContainSubstring("volume web-disk"), ContainSubstring(computev1alpha1.AnnotationRecover+"=5")))

		m.recover(ctx)
		l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
		Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
		Expect(m.volumeGrants(ctx)).To(BeEmpty())
		Expect(m.fences(ctx)).To(BeEmpty())
	})

	// M5 contracts, section 4: the cell leaves an epoch before it learned again of
	// the volume that was added to it. Nothing cuts that volume off, as the Fence
	// names what the record does. No component does anything wrong here, so it is
	// the backend's refusal that keeps the volume at one writer.
	It("waits for the holder of a volume that a cell restored from a backup forgot, and ends once the operator recovers the Machine", func(ctx SpecContext) {
		l := newLab(ctx, cc, 3)
		m := l.deliver(ctx)
		old := l.starts(ctx, m, 6)
		l.settle(ctx)
		snapshot := cc.SnapshotEtcd(ctx)
		m.accept(ctx, m.plug(ctx, "data", "v2", "c-data", 2))
		l.until(ctx, "the host has the added volume", func() bool { return m.volumes.Authorization("c-data.3") != nil && len(l.vm(m, 6).has) == 3 })

		By("the restore, and the loss of the host before the broker delivers the volume again")
		cc.RestoreEtcd(ctx, snapshot)
		l.leader = nil
		l.full = true // no host takes anything behind the restore barrier
		l.lose(ctx, old)
		l.until(ctx, "the next epoch", func() bool { return m.assignment(ctx).Status.Execution.Epoch == 7 })
		Expect(m.fences(ctx)).To(HaveLen(1))
		Expect(m.fences(ctx)[0].Spec.Volumes).To(HaveLen(1), "the cell knows of one volume")

		By("the volume, whose holder nobody cut off")
		m.accept(ctx, m.plug(ctx, "data", "v2", "c-data", 2))
		l.until(ctx, "the backend refuses the next holder", func() bool { return m.answers[eristatus.ReasonInUse] > 0 })
		l.full = false
		l.settle(ctx)
		e := m.assignment(ctx).Status.Execution
		Expect(e.Epoch).To(Equal(int64(7)))
		Expect(e.Release).To(BeNil())
		Expect(e.FenceReason).To(BeEmpty())
		Expect(m.volumes.Usable("c-data.3")).To(BeTrue(), "the lost host may write to it")
		Expect(m.volumes.Usable("c-data.4")).To(BeFalse())
		Expect(l.runs(m, 7)).To(BeNil(), "no guest starts without a disk it is to have")
		c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonInUse))
		Expect(c.Message).To(And(ContainSubstring("volume web-data"), ContainSubstring("c-data.3"), ContainSubstring(computev1alpha1.AnnotationRecover+"=5")))

		m.recover(ctx)
		old.away = false
		l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
		Expect(m.volumes.Usable("c-data.3")).To(BeFalse())
		Expect(m.volumeGrants(ctx)).To(BeEmpty())
	})

	Describe("the end of the assignment", func() {
		gone := func(ctx context.Context, l *lab, m *labMachine) {
			GinkgoHelper()
			l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
			l.settle(ctx)
			Expect(m.executions(ctx)).To(BeEmpty())
			Expect(m.volumeGrants(ctx)).To(BeEmpty())
			Expect(m.networkGrants(ctx)).To(BeEmpty())
			Expect(m.fences(ctx)).To(BeEmpty())
			Expect(m.volumes.AttachmentIDs()).To(BeEmpty())
		}

		It("stops the VM and releases everything, and never raises the epoch", func(ctx SpecContext) {
			l := newLab(ctx, cc, 2)
			m := l.deliver(ctx)
			l.starts(ctx, m, 6)
			m.revoke(ctx)
			l.settle(ctx)
			Expect(l.runs(m, 6)).To(BeNil())
			asg := m.assignment(ctx)
			Expect(asg.Status.Execution.Epoch).To(Equal(int64(6)))
			Expect(asg.Status.Execution.Subjects).To(BeNil())
			Expect(asg.Finalizers).To(BeEmpty())
			Expect(m.broker.Delete(ctx, asg)).To(Succeed())
			gone(ctx, l, m)
		})

		back := func(ctx context.Context, l *lab, m *labMachine) {
			GinkgoHelper()
			hostsReturn(l)
			l.until(ctx, "the copy is gone", func() bool {
				Expect(m.fences(ctx)).To(BeEmpty())
				return m.assignment(ctx) == nil
			})
			Expect(m.fencedUpTo).To(BeEmpty())
			Expect(m.lifted).To(BeEmpty())
		}
		recovered := func(ctx context.Context, l *lab, m *labMachine) {
			GinkgoHelper()
			m.recover(ctx)
			l.settle(ctx)
			Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
			Expect(m.fences(ctx)).To(BeEmpty(), "the Fence is central's")
			hostsReturn(l)
		}
		DescribeTable("waits for a lost host, whose end nobody orders",
			func(ctx SpecContext, goesOn func(context.Context, *lab, *labMachine)) {
				l := newLab(ctx, cc, 3)
				m := l.deliver(ctx)
				l.starts(ctx, m, 6)
				for _, h := range l.hosts {
					l.lose(ctx, h)
				}
				m.revoke(ctx)
				Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
				l.waitsForTheHost(ctx, m)
				Expect(m.assignment(ctx).Finalizers).To(ContainElement(runtimev1alpha1.FinalizerDelegation))
				Expect(m.executions(ctx)[0].DeletionTimestamp.IsZero()).To(BeFalse(), "its end waits for no brake")
				goesOn(ctx, l, m)
				gone(ctx, l, m)
			},
			Entry("more than half of the hosts are Lost, and come back: it lets go without any Fence", back),
			Entry("more than half of the hosts are Lost, and the operator orders the recovery", recovered),
		)

		It("waits for a lost host that the network cannot cut off, and ends all else meanwhile", func(ctx SpecContext) {
			l := newLab(ctx, cc, 3)
			l.declares(ctx, runtimev1alpha1.ExclusionNotProvided, metav1.ConditionTrue)
			m := l.deliver(ctx)
			old := l.starts(ctx, m, 6)
			l.lose(ctx, old)
			m.revoke(ctx)
			Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
			l.settle(ctx)
			c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
			Expect(c).NotTo(BeNil())
			Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostFencingUnavailable))
			Expect(m.assignment(ctx).Finalizers).To(ContainElement(runtimev1alpha1.FinalizerDelegation))
			Expect(m.executions(ctx)).To(HaveLen(1))
			Expect(m.executions(ctx)[0].DeletionTimestamp.IsZero()).To(BeFalse())
			Expect(m.fences(ctx)).To(BeEmpty())
			old.away = false
			gone(ctx, l, m)
		})

		It("cuts a lost host off, and lets go of what is over once that is back", func(ctx SpecContext) {
			l := newLab(ctx, cc, 3)
			m := l.deliver(ctx)
			old := l.starts(ctx, m, 6)
			l.lose(ctx, old)
			m.revoke(ctx)
			Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
			l.settle(ctx)
			asg := m.assignment(ctx)
			Expect(asg.Status.Execution.Epoch).To(Equal(int64(6)))
			Expect(asg.Status.Execution.Subjects).To(BeNil(), "the backends hold nothing any more")
			Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
			By("what waits for the host: its computelet's hold on the VM and its grants, and with them the Fence and the copy")
			Expect(m.executions(ctx)).To(HaveLen(1))
			for _, g := range m.volumeGrants(ctx) {
				Expect(g.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerComputelet))
			}
			Expect(m.fences(ctx)).To(HaveLen(1))
			Expect(m.fences(ctx)[0].Spec.HostAddresses).To(Equal([]string{old.ip}))
			Expect(asg.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerDelegation))
			old.away = false
			gone(ctx, l, m)
		})

		DescribeTable("ends the VM of an epoch that is over whichever provider is away, and goes once its grants are released",
			func(ctx SpecContext, over func(context.Context, *lab, *labMachine), why string) {
				l := newLab(ctx, cc, 3)
				m := l.deliver(ctx)
				l.starts(ctx, m, 6)
				m.away[ssd], m.away[evpn] = true, true
				over(ctx, l, m)
				l.settle(ctx)
				Expect(m.why(ctx)).To(Equal(why))
				m.revoke(ctx)
				Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
				hostsReturn(l)
				l.settle(ctx)
				Expect(l.vm(m, 6)).To(BeNil(), "the VM ends, whoever is away")
				Expect(m.why(ctx)).To(BeEmpty())
				m.away[ssd], m.away[evpn] = false, false
				gone(ctx, l, m)
			},
			Entry("cut off", losesItsHost, runtimev1alpha1.ReasonWaitingForFence),
			Entry("released", func(ctx context.Context, l *lab, m *labMachine) { l.asks(ctx, m, runtimev1alpha1.ReasonTerminated) }, runtimev1alpha1.ReasonReleasing),
		)

		It("lets the guest stop first, however long that takes", func(ctx SpecContext) {
			l := newLab(ctx, cc, 2)
			m := l.deliver(ctx)
			h := l.starts(ctx, m, 6)
			h.stubborn = true
			m.revoke(ctx)
			Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
			l.settle(ctx)
			x := m.current(ctx)
			Expect(x.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
			Expect(x.DeletionTimestamp).To(BeNil())
			Expect(l.vm(m, 6).has).To(HaveLen(2), "nothing is taken from a guest that is to end")
			h.stubborn = false
			gone(ctx, l, m)
		})

		// The assignment ends right after the write that has the name given, so
		// that what follows it was never made.
		DescribeTable("releases a recorded subject whose grant was never made",
			func(ctx SpecContext, after string) {
				l := newLab(ctx, cc, 2)
				m := l.deliver(ctx)
				written := false
				l.late = func(verb string, obj client.Object) {
					written = written || strings.HasPrefix(verb+" "+obj.GetName(), after)
				}
				l.dies = func(int) bool { return written }
				l.until(ctx, "the write "+after, func() bool { return written })
				l.late, l.dies = nil, nil
				Expect(m.volumeGrants(ctx)).To(BeEmpty())
				m.revoke(ctx)
				Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
				gone(ctx, l, m)
				Expect(m.volumes.Unpublished("c-disk.8")).To(BeTrue(), "its backend heard of the release")
			},
			Entry("after the record", "update status web.e5"),
			Entry("after the execution", "create web.e6"),
		)
	})
})

// What a spec has happen to a Machine.

func nothing(context.Context, *lab, *labMachine) {}

// losesItsHost: it runs at its first epoch, and its host is lost.
func losesItsHost(ctx context.Context, l *lab, m *labMachine) {
	GinkgoHelper()
	l.lose(ctx, l.starts(ctx, m, 6))
}

// hostsReturn: every host acts again, and lets go of what is over.
func hostsReturn(l *lab) {
	for _, h := range l.hosts {
		h.away = false
	}
}

// terminatesAt: its VM terminates at epoch, and it runs at the next.
func terminatesAt(ctx context.Context, l *lab, m *labMachine, epoch int64) {
	GinkgoHelper()
	l.starts(ctx, m, epoch)
	l.asks(ctx, m, runtimev1alpha1.ReasonTerminated)
	l.starts(ctx, m, epoch+1)
}

func terminates(ctx context.Context, l *lab, m *labMachine) {
	GinkgoHelper()
	terminatesAt(ctx, l, m, 6)
}

// ends: central ends the assignment, and the copy goes.
func ends(ctx context.Context, l *lab, m *labMachine) {
	GinkgoHelper()
	m.revoke(ctx)
	Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
	l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
}

// everyWrite does run with the leader dying at every sixth write, from each of
// the first six on, so that it dies once after each write there is; and then
// with it dying after every one.
func everyWrite(run func(dies func(write int) bool) int) {
	GinkgoHelper()
	const apart = 6
	for first := range apart {
		By(fmt.Sprintf("the leader changes after the writes %d, %d and so on", first+1, first+1+apart))
		run(func(write int) bool { return write%apart == (first+1)%apart })
	}
	By("the leader changes after every write")
	run(func(int) bool { return true })
}

// realCell is a cell with its real scheduler and controller manager, a delegated Machine, and two hosts whose real computelets run
// on fake providers. comesTo has the volume library do its passes, and plays the
// network's, until done. change, if not nil, is called before the computelets start.
func realCell(ctx context.Context, change func(*labMachine, []*executionHost)) (l *lab, m *labMachine, hosts []*executionHost, comesTo func(what string, done func() bool)) {
	GinkgoHelper()
	own := testenv.StartCell()
	own.Identify(ctx)
	config := testenv.DefaultCellConfiguration()
	config.HostGracePeriod.Duration = 5 * time.Second
	testenv.SetCellConfiguration(ctx, cellAdmin(own), config)
	for _, run := range []func(*testenv.Cell, *runtime.Scheme, testenv.CellProcessOptions) *testenv.Process{testenv.RunCellScheduler, testenv.RunCellControllerManager} {
		p := run(own, testenv.CellScheme(), testenv.CellProcessOptions{})
		DeferCleanup(p.Stop)
	}
	l = newLab(ctx, own, 0)
	m = l.deliver(ctx)
	hosts = []*executionHost{newExecutionHost(own, "p-one", "10.252.0.1"), newExecutionHost(own, "p-two", "10.252.0.2")}
	if change != nil {
		change(m, hosts)
	}
	for _, h := range hosts {
		h.volumes.Authority = m.volumes.Hosts
		if h.volumes.CheckCredential == nil {
			h.volumes.CheckCredential = m.volumes.CheckCredential
		}
		h.volumes.Signer = l.cas.Signer(cellUID, h.name)
		h.start(ctx, l.admin)
		DeferCleanup(func() { h.Stop() })
		// Before the library's first pass: the backend keeps the addresses of a binding's first authorization.
		Eventually(func() []string { return m.addressOf(ctx, h.ref) }).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
		m.reported(ctx, h.ref)
	}
	return l, m, hosts, func(what string, done func() bool) {
		GinkgoHelper()
		Eventually(func() bool {
			l.check(ctx, m)
			m.volumePass(ctx)
			m.networkPass(ctx)
			l.check(ctx, m)
			return done()
		}).WithTimeout(time.Minute).Should(BeTrue(), func() string { return what + l.dump(ctx) })
	}
}
