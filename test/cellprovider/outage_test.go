// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprovider_test

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("connections that fail", func() {
	for name, mode := range map[string]proxyMode{"refuses connections": cut, "answers nothing": stalled} {
		It("keep apart: a cell that "+name+" from the start, central that does later", func() {
			b, inA, inB := newBackends(), newIDs(), newIDs()
			b.delegate(inA, siteA.uid)
			b.delegate(inB, siteB.uid)
			toCentral, toA := newProxy(centralCfg, through), newProxy(siteA.env.AdminConfig(), mode)
			b.start(toCentral, link{siteA, toA}, link{siteB, nil})
			a, other := b.deliver(siteA, inA).run(1), b.deliver(siteB, inB)

			By("the other cell, and central")
			first := other.run(1)
			first.ready()
			c := newCentral(b)
			c.delegated()
			Expect(a.disk.Status.Phase).To(BeEmpty())

			By("central too")
			toCentral.set(mode)
			f := first.fence(runtimev1alpha1.FenceReasonTerminated)
			siteB.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
			siteB.letGo(f)
			other.run(2).ready()

			By("the cell back, central not")
			toA.set(through)
			a.ready()

			By("central back")
			toCentral.set(through)
			newCentral(b).delegated()
		})
	}

	It("serve no cell through another's API: only the connection with the wrong kubeconfig stands still", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteB.uid)
		wrong := *siteB
		wrong.name, wrong.uid, wrong.ranges = siteA.name, siteA.uid, siteA.ranges
		b.start(nil, link{site: &wrong}, link{site: siteB})
		h := siteB.host(siteB.prefix + "9.1")
		b.reports(siteB, h)
		e := b.deliver(siteB, i).run(1)
		e.bind(h)
		e.serving()

		misconfigured := func() map[string]float64 {
			families, err := metrics.Registry.Gather()
			Expect(err).NotTo(HaveOccurred())
			got := map[string]float64{}
			for _, f := range families {
				if f.GetName() == "ectobase_provider_cell_misconfigured" {
					for _, m := range f.GetMetric() {
						got[m.GetLabel()[0].GetValue()] = m.GetGauge().GetValue()
					}
				}
			}
			return got
		}
		Eventually(misconfigured).Should(And(HaveKeyWithValue(siteA.name, 1.0), HaveKeyWithValue(siteB.name, 0.0)))
		for _, req := range b.calls.of("", "AssessHosts") {
			Expect(req.(interface{ GetCellUid() string }).GetCellUid()).NotTo(Equal(siteA.uid))
		}
	})

	It("finish what was under way: central gone in the middle of a Delegate, a cell in the middle of a Fence", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		toCentral, toA := newProxy(centralCfg, through), newProxy(siteA.env.AdminConfig(), through)
		b.start(toCentral, link{siteA, toA})
		e := b.deliver(siteA, i).run(1)
		e.ready()

		c := newCentral(b)
		release := b.network.HoldCall("Delegate", c.nicKey())
		waiting := b.network.Holding("Delegate", c.nicKey())
		c.create()
		Eventually(waiting).Should(BeClosed())
		toCentral.set(cut)
		release()
		Eventually(func() any { return b.network.Delegation(c.subject()) }).ShouldNot(BeNil())

		release = b.volumes.HoldCall("Fence", i.volume)
		waiting = b.volumes.Holding("Fence", i.volume)
		f := e.fence(runtimev1alpha1.FenceReasonTerminated)
		Eventually(waiting).Should(BeClosed())
		toA.set(cut)
		release()
		Eventually(func() bool { return b.volumes.Usable(e.diskID()) }).Should(BeFalse())
		toA.set(through)
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)

		toCentral.set(through)
		c.delegated()
		Expect(b.hooks.count(c.eth0.Name)).To(Equal(1), "prepared once")
		var contexts [][]byte
		for _, r := range b.calls.of(networkRuntime, "Delegate") {
			contexts = append(contexts, r.(interface {
				GetDelegation() *corev1alpha1.Delegation
			}).GetDelegation().GetContext())
		}
		Expect(contexts).To(HaveEach(contexts[0]), "every repetition with the stored context")
	})

	It("lose no answer for good: the backend acted, and the call is made again", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		b.start(nil, reach(siteA)...)
		h := siteA.host(siteA.prefix + "7.1")
		b.reports(siteA, h)
		for _, verb := range []string{"Delegate", "Publish", "AuthorizeHost", "Unpublish", "Fence"} {
			b.volumes.DropAnswers(verb, 1)
		}
		for _, verb := range []string{"Delegate", "Commit", "Withdraw", "Fence", "Unfence"} {
			b.network.DropAnswers(verb, 1)
		}
		c := newCentral(b)
		c.delegated()
		e := b.deliver(siteA, i).run(1)
		e.bind(h)
		e.serving()
		f := e.fence(runtimev1alpha1.FenceReasonTerminated)
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
		siteA.letGo(f)
		e.released()
		for service, verbs := range map[string][]string{volumeRuntime: {"Delegate", "Publish", "AuthorizeHost", "Unpublish", "Fence"},
			networkRuntime: {"Delegate", "Commit", "Withdraw", "Fence", "Unfence"}} {
			for _, verb := range verbs {
				Eventually(func(g Gomega) {
					sent := b.calls.of(service, verb)
					g.Expect(len(sent)).To(BeNumerically(">=", 2), verb)
					g.Expect(proto.Equal(sent[0], sent[1])).To(BeTrue(), "%s was repeated as %v, first %v", verb, sent[1], sent[0])
				}).Should(Succeed())
			}
		}
	})

	It("are over with the first round of assessments: a restarted backend is asked about the cell's hosts before any grant succeeds", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		stop := b.start(newProxy(centralCfg, cut), reach(siteA)...)
		h := siteA.host(siteA.prefix + "7.2")
		b.reports(siteA, h)
		b.network.FailCall("Commit", i.nicKey(), status.Error(codes.Unavailable, "no backend"))
		e := b.deliver(siteA, i).run(1)
		e.bind(h)
		Eventually(func() int { return len(b.calls.of(networkRuntime, "Commit")) }).Should(BeNumerically(">", 0))
		stop()
		b.network.Restart()
		Expect(b.network.Hosts.Assessed(siteA.uid)).To(BeEmpty())

		b.start(newProxy(centralCfg, cut), reach(siteA)...)
		Eventually(func() []*corev1alpha1.HostTarget { return b.network.Hosts.Assessed(siteA.uid) }).Should(HaveLen(1), "while no Commit succeeds")
		b.network.FailCall("Commit", i.nicKey(), nil)
		e.serving()

		By("the backend alone, with the provider running")
		b.network.Restart()
		Eventually(func() []*corev1alpha1.HostTarget { return b.network.Hosts.Assessed(siteA.uid) }).Should(HaveLen(1))
	})

	It("pass the lead on: the next replica serves the cell, and a call of the last one that lands late changes nothing", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		release := b.volumes.HoldCall("Publish", i.volume)
		waiting := b.volumes.Holding("Publish", i.volume)
		toA := newProxy(siteA.env.AdminConfig(), through)
		b.start(nil, link{siteA, toA})
		m := b.deliver(siteA, i)
		first := m.run(1)
		Eventually(waiting).Should(BeClosed())

		By("the leader cut off: the next one takes over once its Leases run out")
		toA.set(cut)
		next := b.replica()
		next.start(nil, reach(siteA)...)
		f := first.fence(runtimev1alpha1.FenceReasonTerminated)
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
		sent := len(b.calls.mutating())
		siteA.letGo(f)
		release()
		second := m.run(2)
		second.ready()
		Eventually(func() bool { return b.volumes.Usable(second.diskID()) }).Should(BeTrue())
		Expect(b.volumes.Usable(first.diskID())).To(BeFalse())
		_, err := b.rawVolumes.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: first.diskID(), VolumeId: i.volume, Epoch: diskGen + 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: i.assignment, CellUid: siteA.uid}})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)

		By("the first back: it follows")
		toA.set(through)
		second.released()
		Expect(b.calls.mutating()).To(HaveLen(sent), "the replica that lost the lead made a call")
	})
})
