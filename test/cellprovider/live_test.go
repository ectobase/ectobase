// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprovider_test

import (
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/testenv"

	"google.golang.org/grpc/codes"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a live migration inside a cell", func() {
	// begin starts a move of a Machine of its own on b's backends, whose providers run: an
	// execution runs, and another is to receive its guest. With central down, the providers
	// hold it beside the first, and it can write nothing.
	n := 0
	begin := func(b *backends) (source, target *execution) {
		GinkgoHelper()
		i := newIDs()
		b.delegate(i, siteA.uid)
		// Addresses of their own: one that another host has too is never cut off.
		n += 2
		h, h2 := siteA.host(fmt.Sprintf("%s8.%d", siteA.prefix, n)), siteA.host(fmt.Sprintf("%s8.%d", siteA.prefix, n+1))
		b.reports(siteA, h)
		b.reports(siteA, h2)
		m := b.deliver(siteA, i)
		source = m.run(1)
		source.bind(h)
		source.serving()

		target = m.receive(2, h2)
		Eventually(func(g Gomega) {
			for _, obj := range []client.Object{target.disk, target.eth0} {
				c := siteA.condition(g, obj, runtimev1alpha1.ConditionReady)
				g.Expect(c).To(And(HaveField("Status", metav1.ConditionTrue), HaveField("Reason", runtimev1alpha1.ReasonMigrationTarget)), "%s: %+v", obj.GetName(), c)
			}
			g.Expect(target.disk.Status.Authorization).NotTo(BeNil(), "its host opens the disk before the guest comes")
			g.Expect(target.eth0.Status.CommittedEpoch).To(Equal(machGen + target.k))
		}).Should(Succeed())
		source.serving() // the traffic still goes there
		return source, target
	}
	begun := func() (b *backends, source, target *execution) {
		GinkgoHelper()
		b = newBackends()
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		source, target = begin(b)
		return b, source, target
	}
	// arrives has the cell make the target's epoch the current one, and its grants Active.
	arrives := func(e *execution) {
		GinkgoHelper()
		writeStatus(e.s, e.s.manager, e.asg, func(a *runtimev1alpha1.MachineInstance) {
			ref := runtimev1alpha1.HostReference{}
			e.inst.Spec.HostRef.DeepCopyInto(&ref)
			now := metav1.Now().Rfc3339Copy()
			a.Status.Execution = e.record(e.k)
			a.Status.Execution.HostRef = &ref
			a.Status.Execution.Previous = &runtimev1alpha1.ExecutionEnd{Reason: runtimev1alpha1.ExecutionMigration, EndedAt: now, AdvancedAt: now}
		})
		e.changes(func(s *runtimev1alpha1.MachineInstanceSpec) { s.Role = runtimev1alpha1.RoleExecution })
		Eventually(func() error {
			if err := e.s.admin.Get(ctx, client.ObjectKeyFromObject(e.disk), e.disk); err != nil {
				return err
			}
			e.disk.Spec.Mode = runtimev1alpha1.GrantModeActive
			return e.s.manager.Update(ctx, e.disk)
		}).Should(Succeed())
		Eventually(func() error {
			if err := e.s.admin.Get(ctx, client.ObjectKeyFromObject(e.eth0), e.eth0); err != nil {
				return err
			}
			e.eth0.Spec.Mode = runtimev1alpha1.GrantModeActive
			return e.s.manager.Update(ctx, e.eth0)
		}).Should(Succeed())
	}
	// left has the source's host say what became of the guest.
	left := func(source *execution) {
		GinkgoHelper()
		source.changes(func(s *runtimev1alpha1.MachineInstanceSpec) {
			s.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: "tcp:b", AttemptID: "a1"}
		})
		writeStatus(source.s, source.s.admin, source.inst, func(x *runtimev1alpha1.MachineInstance) {
			x.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "tcp:b", AttemptID: "a1", Phase: runtimev1alpha1.InstanceMigrationSucceeded, Durable: true}
		})
	}
	tell := func(e *execution) {
		GinkgoHelper()
		writeStatus(e.s, e.s.manager, e.asg, func(a *runtimev1alpha1.MachineInstance) { a.Status.Execution.Migration.HandedOff = "tcp:b" })
	}

	for name, unsure := range map[string]bool{"lets go": false, "cannot say what it wrote": true} {
		It("hands the disk and the traffic to the target, if the source's host "+name, func() {
			b, source, target := begun()
			if unsure {
				b.volumes.FailCall("Unpublish", source.volume, eristatus.New(codes.FailedPrecondition, eristatus.ReasonReleaseUnsure, "no word"))
			}
			tell(target)
			left(source)
			arrives(target)
			target.serving()
			Eventually(func(g Gomega) {
				g.Expect(siteA.condition(g, target.disk, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", runtimev1alpha1.ReasonReady))
				g.Expect(target.disk.Status.PromotedEpoch).To(Equal(diskGen + target.k))
				g.Expect(target.disk.Status.Handover).NotTo(BeNil())
				g.Expect(siteA.condition(g, target.eth0, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", runtimev1alpha1.ReasonReady))
				g.Expect(target.eth0.Status.PromotedEpoch).To(Equal(machGen + target.k))
			}).Should(Succeed())
			Expect(b.volumes.Usable(source.diskID())).To(BeFalse())

			fences := b.calls.of(volumeRuntime, "Fence")
			if unsure {
				Expect(fences).NotTo(BeEmpty())
				Expect(fences[0].(*volumeruntimev1alpha1.FenceRequest).GetReason()).To(Equal(cellconn.ReasonHandover))
				Expect(fences[0].(*volumeruntimev1alpha1.FenceRequest).GetUpToEpoch()).To(Equal(diskGen + source.k))
				Expect(target.disk.Status.Handover.Source).To(Equal(runtimev1alpha1.HandoverFenced))
			} else {
				Expect(fences).To(BeEmpty())
				Expect(target.disk.Status.Handover.Source).To(Equal(runtimev1alpha1.HandoverReleased))
			}
			for _, s := range b.calls.mutating() {
				Expect(delegationOf(s.req).GetAssignmentUid()).To(Equal(source.assignment), "%s: %v", s.verb, s.req)
				Expect(ends(s.req)).To(BeNil(), "%s: %v", s.verb, s.req)
			}
		})
	}

	It("hands one disk over while the Promote of another takes long", func() {
		b := newBackends()
		b.callTimeout = time.Minute // no call times out during the spec
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		promoted := func(g Gomega, e *execution) bool {
			g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(e.disk), e.disk)).To(Succeed())
			return e.disk.Status.PromotedEpoch == diskGen+e.k
		}
		slowSource, slow := begin(b)
		source, target := begin(b)
		release := b.volumes.HoldCall("Promote", slow.volume)
		DeferCleanup(release)
		held := b.volumes.Holding("Promote", slow.volume)
		arrive := func(source, target *execution) {
			GinkgoHelper()
			tell(target)
			left(source)
			arrives(target)
		}
		arrive(slowSource, slow)
		Eventually(held).Should(BeClosed())
		arrive(source, target)
		Eventually(func(g Gomega) { g.Expect(promoted(g, target)).To(BeTrue()) }).Should(Succeed())
		Expect(promoted(Default, slow)).To(BeFalse())

		By("the slow Promote answered")
		release()
		Eventually(func(g Gomega) { g.Expect(promoted(g, slow)).To(BeTrue()) }).Should(Succeed())
	})

	It("lets go of a target that never came to write without a word of its host, and of no other grant", func() {
		b, source, target := begun()
		for _, obj := range []client.Object{source.disk, target.disk, target.eth0} {
			Expect(siteA.manager.Delete(ctx, obj)).To(Succeed())
		}
		Eventually(func(g Gomega) {
			g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(target.disk), target.disk)).To(Succeed())
			g.Expect(target.disk.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerComputelet, runtimev1alpha1.FinalizerDelegation))
			g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(target.eth0), target.eth0)).To(Succeed())
			g.Expect(target.eth0.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerDelegation))
		}).Should(Succeed())
		Expect(b.volumes.AttachmentIDs()).To(ConsistOf(source.diskID()))
		Consistently(func(g Gomega) {
			g.Expect(b.volumes.Usable(source.diskID())).To(BeTrue(), "its host still has it")
		}, "3s").Should(Succeed())
	})
})
