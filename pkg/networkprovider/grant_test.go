// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/pkg/networkprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const commitCall = networkruntimev1alpha1.NetworkRuntime_Commit_FullMethodName

var _ = Describe("grants", func() {
	active, target := runtimev1alpha1.GrantModeActive, runtimev1alpha1.GrantModeMigrationTarget

	// routeOf is the route the backend prefers for Machine m-<machine>'s eth0.
	routeOf := func(b *backend, machine string) func() fake.Route {
		return func() fake.Route {
			r, _ := b.network.Preferred(subject(machine))
			return r
		}
	}

	It("constrains an unplaced grant with the provider's topology and liveMigration, and leaves other classes' grants alone", func() {
		b, other := newBackend(), newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, false)
		theirs := other.newGrant(ns, "db", 1, active, false)

		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPending))
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseConstrained))
			g.Expect(na.Status.AllowedTopology).To(Equal([]metav1.LabelSelector{{MatchLabels: map[string]string{"zone": "a"}}}))
			g.Expect(na.Status.LiveMigration).To(BeTrue())
		}).Should(Succeed())
		Expect(na.Finalizers).To(BeEmpty(), "nothing is prepared before the grant is placed")
		Expect(na.ManagedFields).To(ContainElement(SatisfyAll(
			HaveField("Manager", networkprovider.FieldManager), HaveField("Subresource", "status"))))
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(theirs), theirs)).To(Succeed())
			g.Expect(theirs.Status.Phase).To(BeEmpty())
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("puts its finalizer on a placed grant, prepares it once and makes it Ready with the context, and commits nothing before it is bound", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)

		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(string(na.Status.Context)).To(Equal("ctx:" + string(na.UID)))
			g.Expect(na.Status.AllowedTopology).To(HaveLen(1), "a placed grant keeps its topology")
			g.Expect(na.Status.LiveMigration).To(BeTrue())
		}).Should(Succeed())
		Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerNetworkProvider))
		Consistently(func(g Gomega) {
			g.Expect(b.hooks.preparedCount(na.UID)).To(Equal(1))
			g.Expect(b.calls.count(commitCall)).To(BeZero())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("commits a Ready grant once its binding is at its epoch, records committedEpoch, and commits again every resync", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		By("a binding without a host on record is not committed")
		Expect(central.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithBinding(runtimeac.NetworkBinding().WithData([]byte("vtep-1")...).WithEpoch(1))),
			client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
		Consistently(func() int { return b.calls.count(commitCall) }).WithTimeout(2 * time.Second).Should(BeZero())
		bind(na, "vtep-1")

		Eventually(routeOf(b, "web")).Should(Equal(fake.Route{AttachmentID: string(na.UID), Binding: "vtep-1"}))
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, na).Reason).To(Equal(runtimev1alpha1.ReasonReady))
			g.Expect(na.Status.CommittedEpoch).To(Equal(int64(1)))
			g.Expect(na.Status.CommittedBinding).To(Equal(na.Status.Binding))
		}).Should(Succeed())
		commit := b.calls.requests(commitCall)[0].(*networkruntimev1alpha1.CommitRequest)
		Expect(commit.GetContext()).To(Equal([]byte("ctx:" + string(na.UID))))
		Expect(commit.GetHost().GetName()).To(Equal("host-1"))
		Expect(commit.GetHost().GetUid()).To(Equal("host-1-uid"), "the host central recorded")
		Expect(commit.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
		n := b.calls.count(commitCall)
		Eventually(func() int { return b.calls.count(commitCall) }).WithTimeout(5*time.Second).Should(BeNumerically(">=", n+2),
			"the ERI has no watch: the commit is repeated")
	})

	It("commits a migration target in MIGRATION_TARGET mode, beside the active holder", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		source := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, source).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(source, "vtep-1")
		Eventually(routeOf(b, "web")).Should(HaveField("AttachmentID", string(source.UID)))

		tgt := b.newGrant(ns, "web", 2, target, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, tgt).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(tgt, "vtep-2")
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, tgt).Reason).To(Equal(runtimev1alpha1.ReasonMigrationTarget))
			g.Expect(tgt.Status.CommittedEpoch).To(Equal(int64(2)))
		}).Should(Succeed())
		Consistently(routeOf(b, "web")).WithTimeout(2*time.Second).Should(HaveField("AttachmentID", string(source.UID)),
			"the traffic stays with the active holder until it is promoted")
	})

	It("commits a grant bound without data, as a provider that needs no binding answers", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, "")
		Eventually(routeOf(b, "web")).Should(Equal(fake.Route{AttachmentID: string(na.UID)}))
		Eventually(func(g Gomega) {
			readyOf(g, na)
			g.Expect(na.Status.CommittedEpoch).To(Equal(int64(1)))
			g.Expect(na.Status.CommittedBinding).NotTo(BeNil())
			g.Expect(na.Status.CommittedBinding.Data).To(BeEmpty())
		}).Should(Succeed())
	})

	It("reports BindingConflict when the binding changes for the same attachment, and keeps the committed route", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, "vtep-1")
		Eventually(routeOf(b, "web")).Should(HaveField("Binding", "vtep-1"))

		bind(na, "vtep-2")
		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonBindingConflict))
		}).Should(Succeed())
		Expect(routeOf(b, "web")()).To(HaveField("Binding", "vtep-1"))
		Expect(na.Status.CommittedBinding).To(HaveField("Data", []byte("vtep-1")), "the evidence names the binding committed, not the current one")
		Expect(na.Status.PromotedEpoch).To(BeZero(), "an active holder's no-op Promote is no promotion")
		Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady), "the computelet goes by the phase: the VM keeps running")
	})

	It("holds a grant whose Commit is STALE_EPOCH: Superseded, and no more commits", func() {
		b := newBackend()
		ns := newNamespace()
		_, err := b.raw.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "newer", Subject: subject("web"), Epoch: 2, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-9"),
		})
		Expect(err).NotTo(HaveOccurred())
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, "vtep-1")

		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonSuperseded))
		}).Should(Succeed())
		n := b.calls.count(commitCall)
		Consistently(func() int { return b.calls.count(commitCall) }).WithTimeout(3 * time.Second).Should(Equal(n))
		Expect(routeOf(b, "web")()).To(HaveField("AttachmentID", "newer"))
	})

	It("holds a grant that the backend found invalid until its spec changes, and then commits it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		b.calls.failWith(commitCall, status.Error(codes.InvalidArgument, "no such interface"))
		bind(na, "vtep-1")
		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonInvalid))
		}).Should(Succeed())

		b.calls.failWith(commitCall, nil)
		n := b.calls.count(commitCall)
		Consistently(func() int { return b.calls.count(commitCall) }).WithTimeout(3*time.Second).Should(Equal(n), "what is asked for did not change")

		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			na.Spec.Interface = "eth1"
			g.Expect(central.Update(ctx, na)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(na.Status.CommittedEpoch).To(Equal(int64(1)))
		}).Should(Succeed())
	})

	It("shows that the backend ended the generation of the grant's host", func() {
		b := newBackend()
		b.network.FenceByGeneration(fake.NewGenerations())
		ns := newNamespace()
		By("the host is lost at another interface")
		lost := &corev1alpha1.HostIncarnation{Name: "host-1", Uid: "host-1-uid", Generation: "x"}
		_, err := b.raw.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "other", Subject: subject("db"), Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-1"), Host: lost,
		})
		Expect(err).NotTo(HaveOccurred())
		_, err = b.raw.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: subject("db"), UpToEpoch: 1, Reason: "HostLost", LostHosts: []*corev1alpha1.HostIncarnation{lost}})
		Expect(err).NotTo(HaveOccurred())

		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, "vtep-1")
		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonGenerationEnded))
			g.Expect(c.Message).To(ContainSubstring("host-1"))
		}).Should(Succeed())
		Expect(na.Status.CommittedEpoch).To(BeZero())
	})

	It("reconciles nothing while the endpoint fails its check", func() {
		b := newBackend()
		ns := newNamespace()
		getInfo := identityv1alpha1.Identity_GetInfo_FullMethodName
		b.calls.failWith(getInfo, status.Error(codes.Unavailable, "backend down"))
		b.start()
		na := b.newGrant(ns, "web", 1, active, false)
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())

		b.calls.failWith(getInfo, nil)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseConstrained))
		}).Should(Succeed())
	})

	It("says on a grant that is not Ready yet that its endpoint is not ready, and touches no other", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		ready := b.newGrant(ns, "ready", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, ready).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		// Bound and committed, it is looked at every resync, in the outage too.
		bind(ready, "node-1")
		Eventually(func(g Gomega) {
			readyOf(g, ready)
			g.Expect(ready.Status.CommittedEpoch).To(Equal(ready.Spec.Epoch))
		}).Should(Succeed())
		constrained := b.newGrant(ns, "constrained", 1, active, false)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, constrained).Reason).To(Equal(runtimev1alpha1.ReasonPending))
			g.Expect(constrained.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseConstrained))
		}).Should(Succeed())
		beforeReady, beforeConstrained := ready.DeepCopy(), constrained.DeepCopy()

		By("the endpoint runs, but is not ready")
		b.network.SetUnready(true)
		Eventually(func(g Gomega) {
			p := &networkingv1alpha1.NetworkPlugin{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, p)).To(Succeed())
			g.Expect(meta.IsStatusConditionFalse(p.Status.Conditions, networkingv1alpha1.ConditionNetworkPluginReady)).To(BeTrue())
		}).Should(Succeed())
		says := func(na *runtimev1alpha1.NetworkAttachment) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				c := readyOf(g, na)
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonProviderUnavailable))
				g.Expect(c.Message).To(ContainSubstring("NetworkPlugin " + b.plugin))
			}).Should(Succeed())
		}
		// A Constrained grant is looked at again once something changes it, as
		// its placement does.
		constrained.Annotations = map[string]string{"example.com/touched": "true"}
		Expect(central.Update(ctx, constrained)).To(Succeed())
		says(constrained)
		fresh := b.newGrant(ns, "fresh", 1, active, true)
		says(fresh)
		Expect(fresh.Status.Phase).To(BeEmpty())
		constrained.Status.Conditions, beforeConstrained.Status.Conditions = nil, nil
		Expect(constrained.Status).To(Equal(beforeConstrained.Status), "it only says so")
		said := fresh.ResourceVersion
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(ready), ready)).To(Succeed())
			g.Expect(ready).To(Equal(beforeReady), "a Ready grant is not touched")
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(fresh), fresh)).To(Succeed())
			g.Expect(fresh.ResourceVersion).To(Equal(said), "it says so once")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		b.network.SetUnready(false)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, fresh).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(readyOf(g, constrained).Reason).To(Equal(runtimev1alpha1.ReasonPending))
		}).Should(Succeed())
	})

	It("never commits a grant a Fence of its Machine covers, Complete or not", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e1", Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-web"}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:      1, Reason: runtimev1alpha1.FenceReasonManual,
				Network:   &runtimev1alpha1.FenceNetwork{MachineUID: "m-web", UpToEpoch: 1, Interfaces: []string{"eth0"}},
				Enforcers: []string{"another-class"},
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		bind(na, "vtep-1")

		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonSuperseded))
			g.Expect(c.Message).To(ContainSubstring("web.e1"))
		}).Should(Succeed())
		Consistently(func() int { return b.calls.count(commitCall) }).WithTimeout(2 * time.Second).Should(BeZero())
	})
})
