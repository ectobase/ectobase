// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The parts of a live migration that the stand-ins of lifecycle_standins_test.go play.

// sending is what becomes of a guest that its host is told to send.
type sending int

const (
	guestLeaves   sending = iota
	transferFails         // before anything of it went
	neverEnds             // until the host is told not to send it any more
	leavesUnsaid          // and the host does not say so yet
	keepsDisk             // and the host says so, but not yet that it let go of the disk
)

// goes: the guest runs here.
func (vm *labVM) goes() bool { return !vm.off && !vm.dead && !vm.received && !vm.left }

// modeOf is the mode a provider holds a grant of mode in, and the reason it gives for Ready.
func modeOf(mode runtimev1alpha1.GrantMode) (corev1alpha1.GrantMode, string) {
	if mode == runtimev1alpha1.GrantModeMigrationTarget {
		return corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET, runtimev1alpha1.ReasonMigrationTarget
	}
	return corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, runtimev1alpha1.ReasonReady
}

// promoteNetwork is the network library's: the traffic goes to the target from then on.
func (m *labMachine) promoteNetwork(ctx context.Context, g *runtimev1alpha1.NetworkAttachment) error {
	GinkgoHelper()
	ready := meta.FindStatusCondition(g.Status.Conditions, runtimev1alpha1.ConditionReady)
	if g.Spec.Mode != runtimev1alpha1.GrantModeActive || g.Status.PromotedEpoch != 0 || ready == nil || ready.Reason != runtimev1alpha1.ReasonMigrationTarget {
		return nil
	}
	_, err := m.networks.Promote(ctx, &networkruntimev1alpha1.PromoteRequest{AttachmentId: g.BackendAttachmentID(), Subject: m.nic(g.Spec.Interface),
		Epoch: g.Spec.Epoch, Delegation: delegationRef(g.Spec.AssignmentRef.UID)})
	if err == nil {
		g.Status.PromotedEpoch = g.Spec.Epoch
	}
	return err
}

func endpointOf(x types.UID) string { return "tcp:" + string(x) }

// awaitsGuest is h's computelet's part for the target x: it holds the grants, and says
// where the guest is to be sent.
func (l *lab) awaitsGuest(ctx context.Context, h *labHost, m *labMachine, x *runtimev1alpha1.MachineInstance, grants map[string]*labGrant) {
	GinkgoHelper()
	for _, g := range grants {
		Expect(l.c.Hold(ctx, l.admin, testenv.CellScheme(), g.Object)).To(Succeed())
	}
	if x.Status.Migration == nil {
		l.saysOfMigration(ctx, h, m, x, runtimev1alpha1.InstanceMigrationStatus{Endpoint: endpointOf(x.UID)})
	}
}

func (l *lab) saysOfMigration(ctx context.Context, h *labHost, m *labMachine, x *runtimev1alpha1.MachineInstance, said runtimev1alpha1.InstanceMigrationStatus) {
	GinkgoHelper()
	if x.Status.Migration != nil && *x.Status.Migration == said {
		return
	}
	Expect(writeStatus(ctx, m.delegated, h.c, x, func(x *runtimev1alpha1.MachineInstance) { x.Status.Migration = &said })).To(Succeed())
}

// migrates is h's computelet's part for the VM of x: a guest that was received goes on
// once its grants are Active, and one that is to be sent is sent, or not any more. It
// reports whether the computelet has more to do with the VM.
func (l *lab) migrates(ctx context.Context, h *labHost, m *labMachine, x *runtimev1alpha1.MachineInstance, vm *labVM, grants map[string]*labGrant) bool {
	GinkgoHelper()
	if vm.received {
		for _, g := range grants {
			if !g.ready || !promoted(g.Object) {
				return false
			}
		}
		Expect(x.Spec.Role).To(Equal(runtimev1alpha1.RoleExecution))
		vm.received = false
		return true
	}
	if x.Spec.Migration == nil || x.Spec.Migration.TargetEndpoint == "" {
		Expect(vm.left).To(BeFalse())
		return true
	}
	said := runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: x.Spec.Migration.TargetEndpoint, AttemptID: x.Spec.Migration.AttemptID, Durable: true}
	left := func() bool {
		vm.left = true
		if h.sends == leavesUnsaid {
			return false
		}
		said.Phase, said.TransferStarted, said.DurableWrites = runtimev1alpha1.InstanceMigrationSucceeded, true, true
		l.saysOfMigration(ctx, h, m, x, said)
		if h.sends == keepsDisk {
			return true
		}
		// It says so of the volumes at once, and holds the copies until x goes.
		for _, g := range grants {
			if word := l.word(h, g.Object); word != nil {
				Expect(applyutil.AnnotateHeld(ctx, h.c, l.admin, g.Object, runtimev1alpha1.FinalizerComputelet, word...)).To(Succeed())
			}
		}
		return true
	}
	was := x.Status.Migration
	switch {
	case vm.left:
		return left()
	case was != nil && was.AttemptID == said.AttemptID && was.Durable:
		return true // it stayed
	case x.Spec.Migration.Withdrawn:
		said.Phase = runtimev1alpha1.InstanceMigrationCancelled
	case h.sends == neverEnds:
		said.Phase, said.Durable = runtimev1alpha1.InstanceMigrationRunning, false
	case h.sends != transferFails && l.arrives(ctx, m, said.TargetEndpoint):
		return left()
	default:
		said.Phase, said.Message = runtimev1alpha1.InstanceMigrationFailed, "the target does not answer"
	}
	l.saysOfMigration(ctx, h, m, x, said)
	return true
}

// arrives brings m's guest to the target at endpoint, if that is there.
func (l *lab) arrives(ctx context.Context, m *labMachine, endpoint string) bool {
	GinkgoHelper()
	for _, x := range m.executions(ctx) {
		i := slices.IndexFunc(l.hosts, func(h *labHost) bool { return x.Spec.HostRef != nil && h.uid == x.Spec.HostRef.UID })
		if endpointOf(x.UID) == endpoint && !l.hosts[i].away && x.DeletionTimestamp.IsZero() {
			l.hosts[i].vms[x.UID] = &labVM{m: m, epoch: x.Spec.Epoch, received: true}
			return true
		}
	}
	return false
}

// promoted: g's provider made it the one that is used.
func promoted(g client.Object) bool {
	switch g := g.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return g.Status.PromotedEpoch == g.Spec.Epoch
	case *runtimev1alpha1.NetworkAttachment:
		return g.Status.PromotedEpoch == g.Spec.Epoch
	}
	return false
}

// group puts h in a migration group: its guests can go live to the others there.
func (l *lab) group(ctx context.Context, h *labHost, group string) {
	GinkgoHelper()
	obj := &runtimev1alpha1.Host{}
	Expect(l.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
	metav1.SetMetaDataLabel(&obj.ObjectMeta, runtimev1alpha1.LabelLiveMigration, "true")
	metav1.SetMetaDataLabel(&obj.ObjectMeta, runtimev1alpha1.LabelMigrationGroup, group)
	Expect(l.admin.Update(ctx, obj)).To(Succeed())
}

var _ = Describe("the live migration of delegated Machines off a drained host", Ordered, ContinueOnFailure, func() {
	var cc *testenv.Cell
	BeforeAll(func() {
		cc = testenv.StartCell()
		cc.Identify(context.Background())
	})

	// running is a cell of hosts in one group and a Machine there that can go live, with
	// the host that it runs on.
	running := func(ctx context.Context, hosts int, change ...func(*runtimev1alpha1.MachineInstance)) (*lab, *labMachine, *labHost) {
		GinkgoHelper()
		l := newLab(ctx, cc, hosts)
		for _, h := range l.hosts {
			l.group(ctx, h, "g1")
		}
		m := l.deliver(ctx, change...)
		Expect(writeStatus(ctx, m.delegated, m.broker, m.disk, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.LiveMigration = true })).To(Succeed())
		Expect(writeStatus(ctx, m.delegated, m.broker, m.eth0, func(g *runtimev1alpha1.NetworkAttachment) { g.Status.LiveMigration = true })).To(Succeed())
		return l, m, l.starts(ctx, m, 6)
	}
	// neverOff fails if an execution is told to stop.
	neverOff := func(l *lab) {
		l.late = func(_ string, obj client.Object) {
			if x, ok := obj.(*runtimev1alpha1.MachineInstance); ok && x.Spec.AssignmentRef != nil {
				Expect(x.Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff), "%s is to stop", x.Name)
			}
		}
	}
	// rests: m runs at epoch, and nothing is left of any other. No one was cut off.
	rests := func(ctx context.Context, l *lab, m *labMachine, epoch int64) {
		GinkgoHelper()
		l.settle(ctx)
		Expect(l.runs(m, epoch)).NotTo(BeNil(), "%s", l.dump(ctx))
		Expect(m.fences(ctx)).To(BeEmpty())
		Expect(m.fencedUpTo).To(BeEmpty())
		Expect(m.executions(ctx)).To(HaveLen(1))
		Expect(m.current(ctx).Spec.Role).To(Equal(runtimev1alpha1.RoleExecution))
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf(fmt.Sprintf("c-disk.%d", epoch+2)))
		Expect(m.networks.Held().Attachments).To(ConsistOf(fmt.Sprintf("c-eth0.%d", epoch)))
		Expect(m.assignment(ctx).Status.Execution.Migration).To(BeNil())
		Expect(m.arrives).NotTo(ContainElement(true))
		// The source's grant may be asked for once more before it goes.
		delete(m.answers, eristatus.ReasonStaleEpoch)
		Expect(m.answers).To(BeEmpty())
		vms := 0
		for _, h := range l.hosts {
			vms += len(h.vms)
		}
		Expect(vms).To(Equal(1))
	}
	// on is the host of x.
	on := func(l *lab, x *runtimev1alpha1.MachineInstance) *labHost {
		return l.hosts[slices.IndexFunc(l.hosts, func(h *labHost) bool { return h.uid == x.Spec.HostRef.UID })]
	}
	// target is the execution at epoch, which receives.
	target := func(ctx context.Context, m *labMachine, epoch int64) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		all := m.executions(ctx)
		i := slices.IndexFunc(all, func(x *runtimev1alpha1.MachineInstance) bool { return x.Spec.Epoch == epoch })
		Expect(i).To(BeNumerically(">=", 0), "there is no execution at epoch %d", epoch)
		Expect(all[i].Spec.Role).To(Equal(runtimev1alpha1.RoleMigrationTarget))
		return all[i]
	}

	It("moves the guest without stopping it, there and back", func(ctx SpecContext) {
		l, m, old := running(ctx, 2)
		neverOff(l)
		l.drains(ctx, old, true)
		now := l.starts(ctx, m, 7)
		Expect(now).NotTo(Equal(old))
		rests(ctx, l, m, 7)
		p := m.assignment(ctx).Status.Execution.Previous
		Expect(p.Reason).To(Equal(runtimev1alpha1.ExecutionMigration))
		Expect(p.DurableWrites).To(BeTrue())

		By("the other way round")
		l.drains(ctx, old, false)
		l.drains(ctx, now, true)
		Expect(l.starts(ctx, m, 8)).To(Equal(old))
		rests(ctx, l, m, 8)

		By("no grant is promoted past its epoch, or below none")
		disk, eth0 := m.volumeGrants(ctx)[0], m.networkGrants(ctx)[0]
		for _, epoch := range []int64{disk.Spec.Epoch + 1, -1} {
			disk.Status.PromotedEpoch, eth0.Status.PromotedEpoch = epoch, epoch
			for _, g := range []client.Object{disk, eth0} {
				err := l.admin.Status().Update(ctx, g)
				Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%s promoted at %d: %v", g.GetName(), epoch, err)
				Expect(err).To(MatchError(ContainSubstring("status.promotedEpoch")))
			}
		}
	})

	It("waits with the guest for the source host's word on the disk, and cuts nobody off", func(ctx SpecContext) {
		l, m, old := running(ctx, 2)
		neverOff(l)
		old.sends = keepsDisk
		l.drains(ctx, old, true)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.Epoch).To(BeEquivalentTo(7), "the guest has left")
		Expect(l.vm(m, 7)).NotTo(BeNil())
		Expect(l.runs(m, 6)).To(BeNil())
		Expect(l.runs(m, 7)).To(BeNil(), "it stands still")
		Expect(m.answers).To(HaveKey(eristatus.ReasonReleaseRequired), "the target asked for the disk")
		Expect(m.arrives).To(HaveKeyWithValue("c-disk.9", true), "and writes nothing yet")
		Expect(m.volumes.Usable("c-disk.8")).To(BeTrue(), "the source's host may have a write on its way")
		Expect(m.fencedUpTo).To(BeEmpty())

		By("the word")
		old.sends = guestLeaves
		Expect(l.starts(ctx, m, 7)).NotTo(Equal(old))
		delete(m.answers, eristatus.ReasonReleaseRequired) // it asked until the word was there
		rests(ctx, l, m, 7)
		Expect(m.volumeGrants(ctx)[0].Status.Handover).To(HaveValue(Equal(runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased, Complete: true})),
			"by this the guest keeps its memory")
	})

	It("keeps the guest where it is when the drain is taken back, and never uses the epoch again", func(ctx SpecContext) {
		l, m, old := running(ctx, 2)
		neverOff(l)
		old.sends = neverEnds
		l.drains(ctx, old, true)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.Migration.HandedOff).NotTo(BeEmpty())
		Expect(l.runs(m, 6)).To(Equal(old), "it runs on while it is sent")
		target(ctx, m, 7)
		l.drains(ctx, old, false)
		rests(ctx, l, m, 6)
		Expect(m.assignment(ctx).Status.Execution.LastEpoch).To(BeEquivalentTo(7))

		By("the next drain")
		old.sends = guestLeaves
		l.drains(ctx, old, true)
		l.starts(ctx, m, 8)
		rests(ctx, l, m, 8)
	})

	It("follows the guest if it left all the same", func(ctx SpecContext) {
		l, m, old := running(ctx, 2)
		old.sends = leavesUnsaid
		l.drains(ctx, old, true)
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(BeNil())
		Expect(l.runs(m, 7)).To(BeNil(), "it stands still until the source's host has said it")
		l.drains(ctx, old, false)
		l.settle(ctx)
		Expect(m.assignment(ctx).Status.Execution.Migration.RollingBack).NotTo(BeEmpty())
		Expect(l.vm(m, 7)).NotTo(BeNil(), "nobody ends it without that word")
		old.sends = guestLeaves
		l.starts(ctx, m, 7)
		rests(ctx, l, m, 7)
	})

	DescribeTable("lets go of everything if its assignment ends while the target's host is lost",
		func(ctx SpecContext, atOnce bool) {
			l, m, old := running(ctx, 3)
			old.sends = neverEnds
			l.drains(ctx, old, true)
			l.settle(ctx)
			lost := on(l, target(ctx, m, 7))
			l.lose(ctx, lost)
			if !atOnce {
				l.settle(ctx)
			}
			m.revoke(ctx)
			Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
			l.settle(ctx)
			Expect(l.runs(m, 6)).To(BeNil())
			Expect(m.assignment(ctx).Status.Execution.Subjects).To(BeNil(), "the backends hold nothing any more:\n%s", l.dump(ctx))
			Expect(m.volumes.AttachmentIDs()).To(BeEmpty())
			Expect(m.networks.Held().Attachments).To(BeEmpty())
			Expect(m.fences(ctx)).To(BeEmpty(), "a target never got anything that has to be cut off")

			By("the lost host coming back")
			lost.away = false
			l.setLost(ctx, lost, metav1.ConditionFalse)
			l.until(ctx, "the copy is gone", func() bool { return m.assignment(ctx) == nil })
			l.settle(ctx)
			Expect(m.executions(ctx)).To(BeEmpty())
			Expect(m.volumeGrants(ctx)).To(BeEmpty())
			Expect(m.networkGrants(ctx)).To(BeEmpty())
		},
		Entry("at once", true),
		Entry("after the cell answered the loss", false),
	)

	DescribeTable("goes to another host if the target's is lost",
		func(ctx SpecContext, told bool) {
			l, m, old := running(ctx, 3)
			neverOff(l)
			if told {
				old.sends = neverEnds
			} else {
				l.late = func(_ string, obj client.Object) {
					if a, ok := obj.(*runtimev1alpha1.MachineInstance); ok && a.Name == m.asg.Name && a.Status.Execution != nil && a.Status.Execution.Migration != nil {
						on(l, target(ctx, m, 7)).away = true // before it says where it receives
					}
				}
			}
			l.drains(ctx, old, true)
			l.settle(ctx)
			Expect(m.assignment(ctx).Status.Execution.Migration.HandedOff != "").To(Equal(told))
			lost := on(l, target(ctx, m, 7))
			l.late, old.sends, l.leader.RetryDelay = nil, guestLeaves, time.Nanosecond
			neverOff(l)
			l.lose(ctx, lost)
			Expect(l.starts(ctx, m, 8)).NotTo(Or(Equal(old), Equal(lost)))
			l.settle(ctx)
			Expect(m.fences(ctx)).To(BeEmpty(), "a target never got anything that has to be cut off")
			Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.10"))

			By("the lost host coming back")
			lost.away = false
			l.setLost(ctx, lost, metav1.ConditionFalse)
			rests(ctx, l, m, 8)
		},
		Entry("before the source is told", false),
		Entry("while the guest is sent", true),
	)

	It("moves it offline after the second transfer that failed", func(ctx SpecContext) {
		l, m, old := running(ctx, 2)
		l.leader.RetryDelay = time.Nanosecond
		old.sends = transferFails
		stopped := []int64{}
		l.late = func(_ string, obj client.Object) {
			if x, ok := obj.(*runtimev1alpha1.MachineInstance); ok && x.Spec.AssignmentRef != nil && x.Spec.Power == runtimev1alpha1.PowerOff {
				stopped = append(stopped, m.assignment(ctx).Status.Execution.LastEpoch)
			}
		}
		l.drains(ctx, old, true)
		l.starts(ctx, m, 9)
		rests(ctx, l, m, 9)
		Expect(stopped).NotTo(BeEmpty())
		Expect(stopped[0]).To(BeEquivalentTo(8), "two epochs were used up live")
	})

	It("moves it offline if no host can receive it live", func(ctx SpecContext) {
		l, m, old := running(ctx, 2)
		l.group(ctx, l.hosts[1-slices.Index(l.hosts, old)], "g2")
		l.leader.NoFitTimeout = time.Nanosecond
		l.drains(ctx, old, true)
		l.starts(ctx, m, 7)
		rests(ctx, l, m, 7)
	})

	It("leaves the guest running if it may only go live and no host can receive it", func(ctx SpecContext) {
		l, m, old := running(ctx, 2, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Class.Migration = &runtimev1alpha1.InstanceClassMigration{Modes: []runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeLive}}
		})
		neverOff(l)
		other := l.hosts[1-slices.Index(l.hosts, old)]
		l.group(ctx, other, "g2")
		l.leader.NoFitTimeout = time.Nanosecond
		l.drains(ctx, old, true)
		l.until(ctx, "it says that there is no place", func() bool { return m.why(ctx) == runtimev1alpha1.ReasonNoPlaceInCell })
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(Equal(old))

		By("a host of its group")
		l.group(ctx, other, "g1")
		l.leader.RetryDelay = time.Nanosecond
		l.starts(ctx, m, 7)
		rests(ctx, l, m, 7)
	})

	DescribeTable("cuts the source off if its host is lost meanwhile, and starts the VM anew",
		func(ctx SpecContext, sends sending) {
			l, m, old := running(ctx, 3)
			old.sends = sends
			l.drains(ctx, old, true)
			l.settle(ctx)
			Expect(l.vm(m, 7) != nil).To(Equal(sends == leavesUnsaid))
			l.lose(ctx, old)
			l.starts(ctx, m, 8)
			l.settle(ctx)
			Expect(m.fences(ctx)).To(HaveLen(1))
			Expect(m.fences(ctx)[0].Spec.HostAddresses).To(Equal([]string{old.ip}))
			Expect(l.vm(m, 7)).To(BeNil(), "the guest that had come is not taken for the Machine")
			Expect(m.assignment(ctx).Status.Execution.Previous.Reason).To(Equal(runtimev1alpha1.ExecutionHostLost))
			Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
			Expect(m.volumes.Usable("c-disk.10")).To(BeTrue())
		},
		Entry("while the guest is sent", neverEnds),
		Entry("after the guest left, and nobody heard of it", leavesUnsaid),
	)

	DescribeTable("starts the VM anew if the source ends meanwhile, and its host cannot say where the guest is",
		func(ctx SpecContext, sends sending) {
			l, m, old := running(ctx, 3)
			old.sends = sends
			l.drains(ctx, old, true)
			l.settle(ctx)
			Expect(m.assignment(ctx).Status.Execution.Migration.HandedOff).NotTo(BeEmpty())
			Expect(l.vm(m, 7) != nil).To(Equal(sends == leavesUnsaid))
			l.asks(ctx, m, runtimev1alpha1.ReasonTerminated)
			reached := false
			l.late = func(_ string, obj client.Object) {
				if a, ok := obj.(*runtimev1alpha1.MachineInstance); ok && a.Name == m.asg.Name && a.Status.Execution != nil {
					reached = reached || a.Status.Execution.Epoch == 7
				}
			}
			Expect(l.starts(ctx, m, 8)).NotTo(Equal(old), "that one is drained")
			l.settle(ctx)
			Expect(reached).To(BeFalse(), "the target never becomes the Machine")
			Expect(l.vm(m, 7)).To(BeNil(), "the guest that had come is not taken for the Machine")
			Expect(m.assignment(ctx).Status.Execution.Previous.Reason).To(Equal(runtimev1alpha1.ExecutionTerminated))
			Expect(m.fences(ctx)).To(BeEmpty(), "the source's host is there, and let go of everything")
			Expect(old.vms).To(BeEmpty())
			Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
			Expect(m.volumes.Usable("c-disk.9")).To(BeFalse())
			Expect(m.volumes.Usable("c-disk.10")).To(BeTrue())
		},
		Entry("while the guest is sent", neverEnds),
		Entry("after the guest left, and nobody heard of it", leavesUnsaid),
	)

	DescribeTable("cuts the target off if its host is lost after the guest left, and starts the VM anew",
		func(ctx SpecContext, givenUp bool) {
			l, m, old := running(ctx, 3)
			old.sends = leavesUnsaid
			l.drains(ctx, old, true)
			l.settle(ctx)
			Expect(l.vm(m, 7)).NotTo(BeNil(), "the guest is there")
			lost := on(l, target(ctx, m, 7))
			l.lose(ctx, lost)
			if givenUp {
				l.settle(ctx)
				Expect(m.assignment(ctx).Status.Execution.Migration.RollingBack).NotTo(BeEmpty())
				Expect(m.assignment(ctx).Status.Execution.Epoch).To(BeEquivalentTo(6), "the source has not said it")
				Expect(m.fences(ctx)).To(BeEmpty())
			}
			reached := false
			l.late = func(_ string, obj client.Object) {
				if a, ok := obj.(*runtimev1alpha1.MachineInstance); ok && a.Name == m.asg.Name && a.Status.Execution != nil {
					reached = reached || a.Status.Execution.Epoch == 7
				}
			}
			old.sends = guestLeaves
			Expect(l.starts(ctx, m, 8)).NotTo(Or(Equal(old), Equal(lost)), "the one is drained, the other lost")
			l.settle(ctx)
			Expect(reached).To(BeTrue(), "the epoch follows the guest, also to a lost host")
			Expect(m.fences(ctx)).To(HaveLen(1))
			Expect(m.fences(ctx)[0].Spec.HostAddresses).To(Equal([]string{lost.ip}))
			Expect(m.assignment(ctx).Status.Execution.Previous.Reason).To(Equal(runtimev1alpha1.ExecutionHostLost))
			Expect(old.vms).To(BeEmpty())
			Expect(m.volumes.Usable("c-disk.8")).To(BeFalse())
			Expect(m.volumes.Usable("c-disk.9")).To(BeFalse())
			Expect(m.volumes.Usable("c-disk.10")).To(BeTrue())
		},
		Entry("the source's word comes first", false),
		Entry("the migration was given up for that before the word came", true),
	)

	DescribeTable("ends both if the assignment is revoked meanwhile",
		func(ctx SpecContext, sends sending) {
			l, m, old := running(ctx, 2)
			old.sends = sends
			l.drains(ctx, old, true)
			l.settle(ctx)
			m.revoke(ctx)
			l.settle(ctx)
			if sends == leavesUnsaid {
				Expect(m.executions(ctx)).To(HaveLen(1), "it is not known that the source's guest has stopped")
				old.sends = guestLeaves
				l.settle(ctx)
			}
			Expect(m.assignment(ctx).Status.Execution.Subjects).To(BeNil())
			Expect(m.assignment(ctx).Finalizers).To(BeEmpty())
			Expect(m.executions(ctx)).To(BeEmpty())
			Expect(m.volumes.AttachmentIDs()).To(BeEmpty())
			Expect(m.networks.Held().Attachments).To(BeEmpty())
			Expect(m.fences(ctx)).To(BeEmpty())
			for _, h := range l.hosts {
				Expect(h.vms).To(BeEmpty())
			}
		},
		Entry("while the guest is sent", neverEnds),
		Entry("after the guest left, and nobody heard of it", leavesUnsaid),
	)

	It("goes on after a change of the leader at any write", func(ctx SpecContext) {
		move := func(dies func(int) bool) int {
			l, m, old := running(ctx, 2)
			neverOff(l)
			l.writes, l.dies = 0, dies
			l.drains(ctx, old, true)
			l.starts(ctx, m, 7)
			rests(ctx, l, m, 7)
			return l.writes
		}
		Expect(move(nil)).To(BeNumerically(">", 10))
		everyWrite(move)
	})

	It("takes the migration back after a change of the leader at any write", func(ctx SpecContext) {
		back := func(dies func(int) bool) int {
			l, m, old := running(ctx, 2)
			neverOff(l)
			old.sends = neverEnds
			l.drains(ctx, old, true)
			l.settle(ctx)
			l.writes, l.dies = 0, dies
			l.drains(ctx, old, false)
			rests(ctx, l, m, 6)
			return l.writes
		}
		Expect(back(nil)).To(BeNumerically(">", 4))
		everyWrite(back)
	})
})
