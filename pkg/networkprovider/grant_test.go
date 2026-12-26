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
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/networkprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const delegateCall = networkruntimev1alpha1.NetworkRuntime_Delegate_FullMethodName

var _ = Describe("grants", func() {
	It("constrains an unplaced grant with the provider's topology and liveMigration, and leaves other classes' grants alone", func() {
		b, other := newBackend(), newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", false)
		theirs := other.newGrant(ns, "db", false)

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

	It("puts its finalizer on a placed grant, prepares it once and delegates it to its cell with the context", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", true)

		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(meta.IsStatusConditionTrue(na.Status.Conditions, runtimev1alpha1.ConditionDelegated)).To(BeTrue())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(string(na.Status.Context)).To(Equal("ctx:" + string(na.UID)))
			g.Expect(na.Status.AllowedTopology).To(HaveLen(1), "a placed grant keeps its topology")
			g.Expect(na.Status.LiveMigration).To(BeTrue())
		}).Should(Succeed())
		Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerNetworkProvider))
		Consistently(func(g Gomega) {
			g.Expect(b.hooks.preparedCount(na.UID)).To(Equal(1))
			g.Expect(b.calls.count(delegateCall)).To(BeNumerically("<=", 2), "a pass behind the cache may repeat it, no more")
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("reconciles nothing while the endpoint fails its check", func() {
		b := newBackend()
		ns := newNamespace()
		getInfo := identityv1alpha1.Identity_GetInfo_FullMethodName
		b.calls.failWith(getInfo, status.Error(codes.Unavailable, "backend down"))
		b.start()
		na := b.newGrant(ns, "web", false)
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
		ready := b.newGrant(ns, "ready", true)
		delegated(ready)
		constrained := b.newGrant(ns, "constrained", false)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, constrained).Reason).To(Equal(runtimev1alpha1.ReasonPending))
			g.Expect(constrained.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseConstrained))
		}).Should(Succeed())
		beforeConstrained := constrained.DeepCopy()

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
		// A grant is looked at again once something changes it, as its placement does.
		for _, na := range []*runtimev1alpha1.NetworkAttachment{ready, constrained} {
			na.Annotations = map[string]string{"example.com/touched": "true"}
			Expect(central.Update(ctx, na)).To(Succeed())
		}
		beforeReady := ready.DeepCopy()
		says(constrained)
		fresh := b.newGrant(ns, "fresh", true)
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
})
