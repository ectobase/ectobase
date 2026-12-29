// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprovider_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellagent"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// settle is how long a spec looks at something that must not happen: several
// resyncs of the providers (1 s).
const settle = 4 * time.Second

var _ = Describe("a cell's own grants and Fences", func() {
	It("are served from its API from the grant to the release, with central down from the start", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		h, h2 := siteA.host(siteA.prefix+"1.1"), siteA.host(siteA.prefix+"1.2")
		b.reports(siteA, h)
		b.reports(siteA, h2)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)

		m := b.deliver(siteA, i)
		first := m.run(1)
		first.ready()
		Expect(string(first.eth0.Status.Context)).To(Equal(i.context), "the base grant's context")
		first.bind(h)
		first.serving()

		By("the provider Leases and the cell's own election")
		for _, name := range []string{runtimev1alpha1.VolumeProviderLeaseName(b.pool), runtimev1alpha1.ProviderLeaseName(b.plugin)} {
			Eventually(func() error {
				return siteA.admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name}, &coordinationv1.Lease{})
			}).Should(Succeed(), name)
		}

		By("a Fence, and the next epoch")
		f := first.fence()
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
		Expect(b.volumes.Usable(first.diskID())).To(BeFalse())
		siteA.letGo(f)
		second := m.run(2)
		second.bind(h2)
		second.serving()
		first.released()
		second.serving()
		Expect(b.volumes.Usable(second.diskID())).To(BeTrue(), "the release of the old grant takes nothing from the new one")

		By("every call: this cell's, under this assignment")
		seen := map[string]bool{}
		for _, s := range b.calls.mutating() {
			seen[s.service+"/"+s.verb] = true
			d := delegationOf(s.req)
			Expect(d.GetAssignmentUid()).To(Equal(i.assignment), "%s: %v", s.verb, s.req)
			Expect(d.GetCellUid()).To(Equal(siteA.uid), "%s: %v", s.verb, s.req)
			Expect(ends(s.req)).To(BeNil(), "%s: %v", s.verb, s.req)
		}
		for _, verb := range []string{volumeRuntime + "/Publish", volumeRuntime + "/AuthorizeHost", volumeRuntime + "/Fence", volumeRuntime + "/Unfence", volumeRuntime + "/Unpublish",
			networkRuntime + "/Commit", networkRuntime + "/Fence", networkRuntime + "/Withdraw"} {
			Expect(seen).To(HaveKey(verb))
		}
		Expect(seen).To(HaveLen(8), "no Delegate and no Promote")
	})

	It("never include a copy of central's, the base grants", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		m := b.deliver(siteA, i)

		// The provider is at work: it serves the execution's grants.
		m.run(1).ready()
		copies := []client.Object{m.disk, m.eth0}
		versions := map[string]string{}
		for _, o := range copies {
			Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(o), o)).To(Succeed())
			versions[o.GetName()] = o.GetResourceVersion()
		}
		Consistently(func(g Gomega) {
			for _, o := range copies {
				g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(o), o)).To(Succeed())
				g.Expect(o.GetResourceVersion()).To(Equal(versions[o.GetName()]), o.GetName())
			}
			for _, s := range b.calls.mutating() {
				g.Expect(delegationOf(s.req).GetAssignmentUid()).To(Equal(i.assignment), "%s: %v", s.verb, s.req)
			}
		}).WithTimeout(settle).Should(Succeed())
	})

	It("reach nothing of another cell's Machine", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA, siteB)...)
		h := siteA.host(siteA.prefix + "2.1")
		b.reports(siteA, h)
		own := b.deliver(siteA, i).run(1)
		own.bind(h)
		own.serving()
		volume, network := b.volumes.Delegation(i.volume), b.network.Delegation(i.subject())

		By("cell B claiming cell A's assignment, grants and epochs")
		forged := b.deliver(siteB, i).run(1)
		Eventually(func(g Gomega) {
			c := siteB.condition(g, forged.disk, runtimev1alpha1.ConditionReady)
			g.Expect(c).To(HaveField("Reason", runtimev1alpha1.ReasonDelegatedToAnother))
			g.Expect(c.Message).NotTo(ContainSubstring(siteA.uid))
		}).Should(Succeed())
		Expect(forged.disk.Status.Phase).NotTo(Equal(runtimev1alpha1.GrantPhaseReady))
		Expect(forged.disk.Status.Context).To(BeEmpty())

		By("a Fence of it: done there, as the cell has nothing to cut off, and without effect")
		f := forged.fence()
		siteB.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
		siteB.letGo(f)
		forged.released()
		Consistently(func(g Gomega) {
			g.Expect(b.volumes.Usable(own.diskID())).To(BeTrue())
			route, _ := b.network.Preferred(i.subject())
			g.Expect(route.AttachmentID).To(Equal(own.nicID()))
		}).WithTimeout(settle).Should(Succeed())
		Expect(b.volumes.Delegation(i.volume)).To(Equal(volume))
		Expect(b.network.Delegation(i.subject())).To(Equal(network))
		sent := 0
		for _, s := range b.calls.mutating() {
			if delegationOf(s.req).GetCellUid() == siteB.uid {
				sent++
			}
		}
		Expect(sent).To(BeNumerically(">", 0), "the calls went out as cell B's, and the backends refused them")
	})

	It("name no host address of another cell", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteB.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA, siteB)...)
		foreign, foreign2 := siteA.prefix+"3.1", siteA.prefix+"3.2"
		h := siteB.host(foreign)
		vol := siteB.report(h, runtimev1alpha1.ProviderVolumePool, b.pool, poolUID, foreign)
		net := siteB.report(siteB.host(foreign2), runtimev1alpha1.ProviderNetworkPlugin, b.plugin, testenv.PluginUID, foreign2)

		By("assessed: refused, and shown on the reports")
		for address, r := range map[string]*runtimev1alpha1.HostProviderStatus{foreign: vol, foreign2: net} {
			Eventually(func(g Gomega) {
				c := siteB.condition(g, r, runtimev1alpha1.ConditionProviderReady)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).NotTo(Equal(metav1.ConditionTrue))
				g.Expect(c.Message).To(ContainSubstring(address))
			}).Should(Succeed())
		}
		Expect(b.volumes.Hosts.Assessed(siteB.uid)).To(BeEmpty())
		Expect(b.network.Hosts.Assessed(siteB.uid)).To(BeEmpty())

		By("authorized: refused")
		e := b.deliver(siteB, i).run(1)
		e.ready()
		e.bindVolume(h)
		Eventually(func(g Gomega) {
			c := siteB.condition(g, e.disk, runtimev1alpha1.ConditionAuthorized)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Message).To(ContainSubstring(foreign))
		}).Should(Succeed())
		Expect(b.calls.of(volumeRuntime, "AuthorizeHost")).To(BeEmpty())

		By("fenced: the volume's Failed, and nothing sent; the network's names no address")
		siteB.lose(h)
		f := e.fence()
		Expect(entry(siteB.admin, f, runtimev1alpha1.VolumePoolEnforcer(b.pool), runtimev1alpha1.FenceEnforcerFailed)).To(ContainSubstring(foreign))
		entry(siteB.admin, f, b.plugin, runtimev1alpha1.FenceEnforcerEnforced)
		Expect(b.calls.of(volumeRuntime, "Fence")).To(BeEmpty())
	})

	It("fence a lost host's disk at its addresses and its interface wherever it is, lift the addresses once the host let go, and keep the epoch fenced", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		address := siteA.prefix + "4.1"
		h := siteA.host(address)
		b.reports(siteA, h)
		m := b.deliver(siteA, i)
		e := m.run(1)
		e.bind(h)
		e.serving()
		siteA.lose(h)
		f := e.fence()
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
		Expect(b.volumes.StandingHostAddresses(i.volume)).To(Equal([]string{address}))
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(ContainSubstring("; its interfaces were cut off from the network"))

		By("the Fence is Complete, and nobody says anything of the host: the addresses stay cut off")
		siteA.complete(f)
		Eventually(func(g Gomega) {
			g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			g.Expect(runtimev1alpha1.BlockOf(f, b.volumeEnforcer())).To(Equal(runtimev1alpha1.FenceBlockStands))
			g.Expect(runtimev1alpha1.EnforcerStatus(f, b.volumeEnforcer()).Message).To(ContainSubstring(address))
		}).Should(Succeed())
		Consistently(func() []string { return b.volumes.StandingHostAddresses(i.volume) }).WithTimeout(settle).Should(Equal([]string{address}))

		By("the host let go: nothing stands but the epoch")
		siteA.letGo(f)
		Expect(b.volumes.StandingHostAddresses(i.volume)).To(BeEmpty())
		_, err := b.rawVolumes.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: e.diskID(), VolumeId: i.volume, Epoch: diskGen + 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: i.assignment, CellUid: siteA.uid}})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)
		_, err = b.rawNetwork.Commit(ctx, &networkruntimev1alpha1.CommitRequest{AttachmentId: e.nicID(), Subject: i.subject(), Epoch: machGen + 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep"), Context: []byte(i.context), Host: &corev1alpha1.HostIncarnation{Name: h.Name, Uid: string(h.UID)},
			Delegation: &corev1alpha1.DelegationRef{AssignmentUid: i.assignment, CellUid: siteA.uid}})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)
	})

	It("wait for the operator's word on a lost host the Fence names no address of", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		h := siteA.host()
		b.reports(siteA, h)
		m := b.deliver(siteA, i)
		e := m.run(1)
		e.bind(h)
		e.serving()
		siteA.lose(h)
		f := e.fence()
		Expect(entry(siteA.admin, f, runtimev1alpha1.VolumePoolEnforcer(b.pool), runtimev1alpha1.FenceEnforcerFailed)).
			To(ContainSubstring("annotate this Fence " + runtimev1alpha1.AnnotationHostExclusionConfirmed))
		entry(siteA.admin, f, b.plugin, runtimev1alpha1.FenceEnforcerEnforced)

		By("fenced all the same")
		cell := &corev1alpha1.DelegationRef{AssignmentUid: i.assignment, CellUid: siteA.uid}
		_, err := b.rawVolumes.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: e.diskID(), VolumeId: i.volume, Epoch: diskGen + 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: cell})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)

		By("the cell's admin confirming that the host is off")
		Eventually(func(g Gomega) {
			g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed, "powered off")
			g.Expect(siteA.admin.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
	})

	It("show each refusal as the cell's controller acts on it, and are tried again while it can end", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		h := siteA.host(siteA.prefix + "5.1")
		b.reports(siteA, h)
		m := b.deliver(siteA, i)
		b.volumes.FailCall("Publish", i.volume, eristatus.InUse("a holder"))
		e := m.run(1)
		for _, c := range []struct {
			err    error
			reason string
		}{
			{eristatus.InUse("a holder"), runtimev1alpha1.ReasonInUse},
			{eristatus.NotDelegated("none"), runtimev1alpha1.ReasonNotDelegated},
			{eristatus.DelegatedToAnother("other"), runtimev1alpha1.ReasonDelegatedToAnother},
			{status.Error(codes.Unimplemented, "old"), runtimev1alpha1.ReasonProviderNotReady},
		} {
			b.volumes.FailCall("Publish", i.volume, c.err)
			Eventually(func(g Gomega) {
				g.Expect(siteA.condition(g, e.disk, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", c.reason))
			}).Should(Succeed())
		}
		b.volumes.FailCall("Publish", i.volume, nil)
		e.ready()

		By("a Commit")
		e.place(h)
		b.network.FailCall("Commit", i.nicKey(), eristatus.InUse("a holder"))
		e.bindInterface(h)
		reason := func(g Gomega) string { return siteA.condition(g, e.eth0, runtimev1alpha1.ConditionReady).Reason }
		Eventually(func(g Gomega) { g.Expect(reason(g)).To(Equal(runtimev1alpha1.ReasonInUse)) }).Should(Succeed())
		b.network.FailCall("Commit", i.nicKey(), nil)
		Eventually(func(g Gomega) { g.Expect(reason(g)).To(Equal(runtimev1alpha1.ReasonReady)) }).Should(Succeed())

		By("one that is final")
		b.volumes.FailCall("Publish", i.volume, eristatus.DelegationEnded("ended"))
		f := e.fence()
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
		siteA.letGo(f)
		next := m.run(2)
		Eventually(func(g Gomega) {
			for _, disk := range []client.Object{e.disk, next.disk} {
				g.Expect(siteA.condition(g, disk, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", runtimev1alpha1.ReasonDelegationEnded))
			}
		}).Should(Succeed())
		sent := len(b.calls.of(volumeRuntime, "Publish"))
		Consistently(func() int { return len(b.calls.of(volumeRuntime, "Publish")) }).WithTimeout(settle).Should(Equal(sent))
	})

	It("are released and fenced once the delegation is over, and not while the backend knows of none", func() {
		b, i := newBackends(), newIDs()
		b.delegate(i, siteA.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		m := b.deliver(siteA, i)
		e := m.run(1)
		e.ready()

		By("NOT_DELEGATED: neither")
		not := eristatus.NotDelegated("none")
		b.volumes.FailCall("Fence", i.volume, not)
		b.network.FailCall("Fence", i.nicKey(), not)
		b.volumes.FailCall("Unpublish", i.volume, not)
		b.network.FailCall("Withdraw", i.nicKey(), not)
		f := e.fence()
		for _, message := range siteA.entries(f, runtimev1alpha1.FenceEnforcerFailed) {
			Expect(message).To(HavePrefix(runtimev1alpha1.ReasonNotDelegated))
		}
		grants := []client.Object{e.disk, e.eth0}
		for _, g := range grants {
			Expect(siteA.manager.Delete(ctx, g)).To(Succeed())
		}
		held := func(g Gomega) {
			g.Expect(siteA.condition(g, e.disk, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", runtimev1alpha1.ReasonNotDelegated))
			g.Expect(e.disk.Finalizers).To(ContainElement(storagev1alpha1.FinalizerVolumeProvider))
			g.Expect(siteA.condition(g, e.eth0, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", runtimev1alpha1.ReasonNotDelegated))
			g.Expect(e.eth0.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerNetworkProvider))
		}
		Eventually(held).Should(Succeed())
		Consistently(held).WithTimeout(settle).Should(Succeed())

		By("a NetworkRuntime that answers NotFound: neither")
		b.network.FailCall("Fence", i.nicKey(), status.Error(codes.NotFound, "none"))
		b.network.FailCall("Withdraw", i.nicKey(), status.Error(codes.NotFound, "none"))
		Consistently(func(g Gomega) {
			g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(e.eth0), e.eth0)).To(Succeed())
			g.Expect(e.eth0.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerNetworkProvider))
			g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			g.Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
		}).WithTimeout(settle).Should(Succeed())

		By("over: both, whichever way the backend says it")
		b.volumes.FailCall("Fence", i.volume, eristatus.DelegationEnded("ended"))
		b.volumes.FailCall("Unpublish", i.volume, eristatus.DelegationEnded("ended"))
		b.network.FailCall("Fence", i.nicKey(), eristatus.DelegatedToAnother("other"))
		b.network.FailCall("Withdraw", i.nicKey(), eristatus.DelegatedToAnother("other"))
		siteA.entries(f, runtimev1alpha1.FenceEnforcerEnforced)
		Eventually(func(g Gomega) {
			for _, o := range grants {
				g.Expect(siteA.admin.Get(ctx, client.ObjectKeyFromObject(o), o)).To(Succeed())
				g.Expect(o.GetFinalizers()).To(Equal([]string{runtimev1alpha1.FinalizerDelegation}))
			}
		}).Should(Succeed())
	})

	It("send changed storage addresses at once for the grants of that host only", func() {
		b, a, other := newBackends(), newIDs(), newIDs()
		b.delegate(a, siteA.uid)
		b.delegate(other, siteA.uid)
		b.start(testenv.NewProxy(centralCfg, testenv.Cut), reach(siteA)...)
		h, h2 := siteA.host(siteA.prefix+"10.1"), siteA.host(siteA.prefix+"10.2")
		report := b.reports(siteA, h)
		b.reports(siteA, h2)
		for host, id := range map[*runtimev1alpha1.Host]ids{h: a, h2: other} {
			e := b.deliver(siteA, id).run(1)
			e.bind(host)
			e.serving()
		}
		calls := func() int { return len(b.calls.of(volumeRuntime, "AuthorizeHost")) }
		b.calls.quietGrants()
		before := calls()

		next := report.DeepCopy()
		next.Spec.Addresses = []string{siteA.prefix + "10.3"}
		Expect(siteA.agent.Patch(ctx, next, client.MergeFrom(report))).To(Succeed())
		Eventually(calls).WithTimeout(12 * time.Second).Should(BeNumerically(">", before))
		b.calls.quietGrants()
		for _, call := range b.calls.of(volumeRuntime, "AuthorizeHost")[before:] {
			req := call.(*volumeruntimev1alpha1.AuthorizeHostRequest)
			Expect(req.GetHost().GetUid()).To(Equal(string(h.UID)))
			Expect(req.GetAddresses()).To(Equal(next.Spec.Addresses))
		}
	})

	It("have their hosts assessed as the cell's own, which it then reports", func() {
		b := newBackends()
		b.start(nil, reach(siteA, siteB)...)
		uids := map[string]types.UID{}
		var reports []*runtimev1alpha1.HostProviderStatus
		for _, s := range []*site{siteA, siteB} {
			h := s.host(s.prefix + "6.1")
			uids[s.uid] = h.UID
			reports = append(reports, s.report(h, runtimev1alpha1.ProviderVolumePool, b.pool, poolUID, s.prefix+"6.1"),
				s.report(h, runtimev1alpha1.ProviderNetworkPlugin, b.plugin, testenv.PluginUID, s.prefix+"6.1"))
		}
		for n, r := range reports {
			s := []*site{siteA, siteB}[n/2]
			Eventually(func(g Gomega) {
				c := s.condition(g, r, runtimev1alpha1.ConditionProviderReady)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(r.Status.ObservedHostUID).To(Equal(r.Spec.HostRef.UID))
			}).Should(Succeed(), "%s in cell %s", r.Name, s.name)
		}

		By("the cell agent having written them over, as it does while no provider has the Lease")
		for n, r := range reports {
			s := []*site{siteA, siteB}[n/2]
			want := r.DeepCopy().Status
			writeStatus(s, s.agent, r, func(r *runtimev1alpha1.HostProviderStatus) {
				r.Status = cellagent.ReflectionLost(r.Status, metav1.Now())
				r.Status.Incidents = append(r.Status.Incidents, runtimev1alpha1.ProviderIncident{ID: "closed-since", Scope: runtimev1alpha1.IncidentScopeHost})
			})
			Eventually(func(g Gomega) {
				c := s.condition(g, r, runtimev1alpha1.ConditionProviderReady)
				g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(r.Status.ExclusionGuarantee).To(Equal(want.ExclusionGuarantee))
				g.Expect(r.Status.Incidents).To(Equal(want.Incidents))
			}).Should(Succeed(), "%s in cell %s", r.Name, s.name)
		}
		for uid, host := range uids {
			for _, assessed := range [][]*corev1alpha1.HostTarget{b.volumes.Hosts.Assessed(uid), b.network.Hosts.Assessed(uid)} {
				Expect(assessed).To(HaveLen(1))
				Expect(assessed[0].GetHost().GetUid()).To(Equal(string(host)))
			}
		}
		for _, r := range b.calls.of(volumeRuntime, "AssessHosts") {
			if req := r.(*volumeruntimev1alpha1.AssessHostsRequest); req.GetCellUid() == "" {
				Expect(req.GetHosts()).To(BeEmpty(), "a cell's hosts assessed as central's")
			}
		}
	})
})
