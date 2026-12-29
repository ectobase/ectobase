// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// machineUID returns the UID of na's Machine.
func machineUID(na *runtimev1alpha1.NetworkAttachment) types.UID {
	return types.UID(na.Labels[runtimev1alpha1.LabelMachineUID])
}

var _ = Describe("a grant's registration", func() {
	// reregister takes b's NetworkPlugin away and registers it again.
	reregister := func(b *backend) {
		old := b.registration()
		testenv.LoseRegistration(ctx, "networkplugins", b.plugin)
		Expect(b.registration()).NotTo(Equal(old))
	}
	// refused waits until na shows that nobody serves it.
	refused := func(na *runtimev1alpha1.NetworkAttachment, message ...any) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			c := readyOf(g, na)
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoProvider))
			g.Expect(c.Message).To(SatisfyAll(ContainSubstring("is another provider"), ContainSubstring(message[0].(string), message[1:]...)))
		}).Should(Succeed())
	}
	fenceOf := func(na *runtimev1alpha1.NetworkAttachment, plugin string) *runtimev1alpha1.Fence {
		uid := na.Labels[runtimev1alpha1.LabelMachineUID]
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: na.Namespace, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: na.Labels[runtimev1alpha1.LabelMachine], UID: machineUID(na)}, na.Spec.Epoch), Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: uid}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: na.Labels[runtimev1alpha1.LabelMachine], UID: machineUID(na)},
				Epoch:      na.Spec.Epoch, Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: []string{"10.0.0.1"}, Enforcers: []string{plugin},
				Network: &runtimev1alpha1.FenceNetwork{MachineUID: machineUID(na), Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: plugin, Interfaces: []runtimev1alpha1.FenceInterface{{Name: na.Spec.Interface, UpToEpoch: na.Spec.Epoch}}}}},
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		return f
	}
	enforcer := func(f *runtimev1alpha1.Fence, plugin string) func(Gomega) runtimev1alpha1.FenceEnforcerPhase {
		return func(g Gomega) runtimev1alpha1.FenceEnforcerPhase {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			if e := runtimev1alpha1.EnforcerStatus(f, plugin); e != nil {
				return e.Phase
			}
			return ""
		}
	}

	It("inherits nothing when the plugin is registered again: no call, and teardown held until an operator confirms it", func() {
		b := newBackend()
		ns := newNamespace()
		stop := b.run()
		na := b.newGrant(ns, "web", true)
		delegated(na)
		stop()
		unplaced := b.newGrant(ns, "db", false)

		By("another provider registered under the name, with a backend of its own")
		reregister(b)
		next := newBackend()
		next.plugin = b.plugin
		next.start()
		delegated(next.newGrant(ns, "new", true))

		refused(na, "remove the finalizer %s", runtimev1alpha1.FinalizerNetworkProvider)
		Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		Expect(meta.IsStatusConditionTrue(na.Status.Conditions, runtimev1alpha1.ConditionDelegated)).To(BeTrue(), "what the earlier provider delegated stays on record")
		refused(unplaced, "belongs to the registration")
		Expect(unplaced.Status.Phase).To(BeEmpty(), "a grant nobody constrained must not be placed")

		By("a Fence and the grant's deletion wait: the backend's NotFound proves nothing")
		notFound := status.Error(codes.NotFound, "no such attachment")
		next.calls.failWith(withdrawCall, notFound)
		next.calls.failWith(fenceCall, notFound)
		f := fenceOf(na, b.plugin)
		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(enforcer(f, b.plugin)).Should(Equal(runtimev1alpha1.FenceEnforcerFailed))
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(ContainSubstring("NetworkAttachment " + na.Name))
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerNetworkProvider))
			g.Expect(enforcer(f, b.plugin)(g)).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(next.hooks.preparedCount(na.UID)).To(BeZero())
		Expect(next.hooks.releasedCount(na.UID)).To(BeZero())
		Expect(next.network.Delegation(subject("new"))).NotTo(BeNil(), "its own grant is delegated")
		for _, machine := range []string{"web", "db"} {
			Expect(next.network.Delegation(subject(machine))).To(BeNil(), "nothing of %s", machine)
		}
		for _, call := range []string{withdrawCall, fenceCall} {
			Expect(next.calls.count(call)).To(BeZero(), call)
		}

		By("the operator confirms the teardown")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			controllerutil.RemoveFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider)
			g.Expect(central.Update(ctx, na)).To(Succeed())
		}).Should(Succeed())
		Eventually(enforcer(f, b.plugin)).Should(Equal(runtimev1alpha1.FenceEnforcerEnforced))
	})

	It("is read anew by a running provider: an earlier registration's grant is not withdrawn as it goes", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", true)
		delegated(na)

		reregister(b)
		Expect(central.Delete(ctx, na)).To(Succeed())
		refused(na, "remove the finalizer %s", runtimev1alpha1.FinalizerNetworkProvider)
		Consistently(func(g Gomega) {
			g.Expect(b.calls.count(withdrawCall)).To(BeZero())
			g.Expect(b.network.Delegation(subject("web")).Ended).To(BeFalse())
			g.Expect(b.hooks.releasedCount(na.UID)).To(BeZero())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("outlives a restart: the next process leaves the delegated grant as it is, and ends its delegation as it goes", func() {
		b := newBackend()
		ns := newNamespace()
		stop := b.run()
		na := b.newGrant(ns, "web", true)
		delegated(na)
		stop()

		b.network.Restart()
		b.start()
		// A grant of its own shows that the next process works.
		delegated(b.newGrant(ns, "db", true))
		after := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(na), after)).To(Succeed())
		Expect(after).To(Equal(na))
		Expect(b.hooks.preparedCount(na.UID)).To(Equal(1))
		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(na), na) }).Should(Satisfy(isNotFound))
		Expect(b.network.Delegation(subject("web")).Ended).To(BeTrue())
		Expect(b.hooks.releasedCount(na.UID)).To(BeNumerically(">=", 1))
	})
})
