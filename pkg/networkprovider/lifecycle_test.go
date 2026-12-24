// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	promoteCall  = networkruntimev1alpha1.NetworkRuntime_Promote_FullMethodName
	withdrawCall = networkruntimev1alpha1.NetworkRuntime_Withdraw_FullMethodName
	// foreign is a finalizer of another holder, as the broker's.
	foreign = "example.ectobase.dev/hold"
)

var _ = Describe("switch-over and release", func() {
	active, target := runtimev1alpha1.GrantModeActive, runtimev1alpha1.GrantModeMigrationTarget

	routeOf := func(b *backend, machine string) func() fake.Route {
		return func() fake.Route {
			r, _ := b.network.Preferred(subject(machine))
			return r
		}
	}
	// committedAt waits until na is committed with a binding on node.
	committedAt := func(na *runtimev1alpha1.NetworkAttachment, node string) {
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, node)
		Eventually(func(g Gomega) {
			readyOf(g, na)
			g.Expect(na.Status.CommittedEpoch).To(Equal(na.Spec.Epoch))
		}).Should(Succeed())
	}
	// migrating commits web's source e1 on vtep-1 and its target e2 on vtep-2.
	migrating := func(b *backend, ns string) (source, tgt *runtimev1alpha1.NetworkAttachment) {
		source = b.newGrant(ns, "web", 1, active, true)
		committedAt(source, "vtep-1")
		tgt = b.newGrant(ns, "web", 2, target, true)
		committedAt(tgt, "vtep-2")
		return source, tgt
	}

	It("promotes a migration target that turned Active, records promotedEpoch, and the route flips", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		source, tgt := migrating(b, ns)
		Expect(routeOf(b, "web")()).To(HaveField("AttachmentID", string(source.UID)))

		setMode(tgt, active)
		Eventually(routeOf(b, "web")).Should(Equal(fake.Route{AttachmentID: string(tgt.UID), Binding: "vtep-2"}))
		Eventually(func(g Gomega) {
			c := readyOf(g, tgt)
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonReady))
			g.Expect(tgt.Status.PromotedEpoch).To(Equal(int64(2)))
		}).Should(Succeed())
		Expect(central.Get(ctx, client.ObjectKeyFromObject(source), source)).To(Succeed())
		Expect(source.Status.PromotedEpoch).To(BeZero(), "a grant committed Active is never promoted")
	})

	It("writes nothing when a Promote answers STALE_EPOCH", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		_, tgt := migrating(b, ns)
		b.calls.failWith(commitCall, eristatus.Conflict("held as a target"))
		b.calls.failWith(promoteCall, eristatus.StaleEpoch("superseded"))
		before := tgt.Generation

		setMode(tgt, active)
		Eventually(func() int { return b.calls.count(promoteCall) }).Should(BeNumerically(">=", 1))
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(tgt), tgt)).To(Succeed())
			g.Expect(tgt.Generation).To(BeNumerically(">", before))
			c := meta.FindStatusCondition(tgt.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.ObservedGeneration).To(Equal(before), "nothing is written")
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonMigrationTarget), "nothing is written")
			g.Expect(tgt.Status.PromotedEpoch).To(BeZero())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("withdraws, releases and lets go a deleted grant once no other finalizer holds it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		committedAt(na, "vtep-1")
		Eventually(routeOf(b, "web")).Should(HaveField("AttachmentID", string(na.UID)))

		setForeign(na, true)
		Expect(central.Delete(ctx, na)).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerNetworkProvider))
			g.Expect(routeOf(b, "web")()).To(HaveField("AttachmentID", string(na.UID)), "routes stay while the host may still use the interface")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		setForeign(na, false)
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(na), na) }).Should(Satisfy(isNotFound))
		Expect(routeOf(b, "web")()).To(Equal(fake.Route{}))
		Expect(b.hooks.releasedOnce(na.UID)).To(BeTrue())
	})

	It("withdraws a deleted grant a Complete Fence covers, though another finalizer still holds it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		committedAt(na, "vtep-1")

		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e1", Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-web"}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:      1, Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: []string{"10.0.0.1"},
				Network:   &runtimev1alpha1.FenceNetwork{MachineUID: "m-web", UpToEpoch: 1, Interfaces: []string{"eth0"}},
				Enforcers: []string{b.plugin},
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		enforced := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithEnforcers(
			runtimeac.FenceEnforcerStatus().WithName(b.plugin).WithPhase(runtimev1alpha1.FenceEnforcerEnforced).WithObservedGeneration(f.Generation)))
		Expect(b.provider.Status().Apply(ctx, enforced, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(b.plugin)), client.ForceOwnership)).To(Succeed())
		complete := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithConditions(
			metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonEnforced).WithMessage("enforced").WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, complete, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())

		setForeign(na, true)
		DeferCleanup(func() {
			if err := central.Get(ctx, client.ObjectKeyFromObject(na), na); err == nil {
				controllerutil.RemoveFinalizer(na, foreign)
				_ = central.Update(ctx, na)
			}
		})
		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ConsistOf(foreign))
		}).Should(Succeed())
		Expect(routeOf(b, "web")()).To(Equal(fake.Route{}))
		Expect(b.hooks.releasedOnce(na.UID)).To(BeTrue())
	})

	It("withdraws and releases a grant that was never committed", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(na), na) }).Should(Satisfy(isNotFound))
		Expect(b.calls.count(withdrawCall)).To(BeNumerically(">=", 1))
		Expect(b.hooks.releasedOnce(na.UID)).To(BeTrue())
	})

	It("records the promote of a target whose Commit after the Promote failed for a passing reason", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		_, tgt := migrating(b, ns)
		b.calls.failAfter(promoteCall, commitCall, status.Error(codes.Unavailable, "the backend blinked"))

		setMode(tgt, active)
		Eventually(func(g Gomega) {
			readyOf(g, tgt)
			g.Expect(tgt.Status.PromotedEpoch).To(Equal(int64(2)), "the backend promoted it")
		}).Should(Succeed())
		Eventually(routeOf(b, "web")).Should(HaveField("AttachmentID", string(tgt.UID)))
	})
})

// setForeign adds (want) or removes the foreign finalizer on na, retrying
// while the networkprovider's own writes change it in between.
func setForeign(na *runtimev1alpha1.NetworkAttachment, want bool) {
	Eventually(func(g Gomega) {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		if want {
			controllerutil.AddFinalizer(na, foreign)
		} else {
			controllerutil.RemoveFinalizer(na, foreign)
		}
		g.Expect(central.Update(ctx, na)).To(Succeed())
	}).Should(Succeed())
}
