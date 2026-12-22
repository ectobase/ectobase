// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// machineUID returns the UID of na's Machine.
func machineUID(na *runtimev1alpha1.NetworkAttachment) types.UID {
	return types.UID(na.Labels[runtimev1alpha1.LabelMachineUID])
}

var _ = Describe("a grant's registration", func() {
	const active = runtimev1alpha1.GrantModeActive

	// reregister deletes b's NetworkPlugin and registers it again.
	reregister := func(b *backend) {
		old := b.registration()
		Expect(central.Delete(ctx, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: b.plugin}})).To(Succeed())
		Expect(b.registration()).NotTo(Equal(old))
	}
	// committed waits until na, bound, is committed.
	committed := func(na *runtimev1alpha1.NetworkAttachment) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(na.Status.CommittedEpoch).To(Equal(na.Spec.Epoch))
		}).Should(Succeed())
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
			ObjectMeta: metav1.ObjectMeta{Namespace: na.Namespace, Name: fmt.Sprintf("%s.e%d", na.Labels[runtimev1alpha1.LabelMachine], na.Spec.Epoch), Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: uid}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: na.Labels[runtimev1alpha1.LabelMachine], UID: machineUID(na)},
				Epoch:      na.Spec.Epoch, Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: []string{"10.0.0.1"}, Enforcers: []string{plugin},
				Network: &runtimev1alpha1.FenceNetwork{MachineUID: machineUID(na), UpToEpoch: na.Spec.Epoch, Interfaces: []string{na.Spec.Interface}},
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
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, "node-1")
		committed(na)
		stop()
		unplaced := b.newGrant(ns, "db", 1, active, false)

		By("another provider registered under the name, with a backend of its own")
		reregister(b)
		next := newBackend()
		next.plugin = b.plugin
		next.start()
		ours := next.newGrant(ns, "new", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, ours).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())

		refused(na, "remove the finalizer %s", runtimev1alpha1.FinalizerNetworkProvider)
		Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		Expect(na.Status.CommittedBinding).NotTo(BeNil(), "what the earlier provider committed stays on record")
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
		Expect(next.hooks.releasedOnce(na.UID)).To(BeFalse())
		for _, call := range []string{commitCall, networkruntimev1alpha1.NetworkRuntime_Promote_FullMethodName, withdrawCall, fenceCall} {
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

	It("is read anew by a running provider: the commits of an earlier registration's grant stop", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, "node-1")
		committed(na)

		reregister(b)
		refused(na, "remove the finalizer %s", runtimev1alpha1.FinalizerNetworkProvider)
		commits := b.calls.count(commitCall)
		Consistently(func() int { return b.calls.count(commitCall) }).WithTimeout(3 * time.Second).Should(Equal(commits))
	})

	It("outlives a restart: the next process commits the grant again, and withdraws it as it goes", func() {
		b := newBackend()
		ns := newNamespace()
		stop := b.run()
		na := b.newGrant(ns, "web", 1, active, true)
		Eventually(func(g Gomega) { g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		bind(na, "node-1")
		committed(na)
		stop()

		commits := b.calls.count(commitCall)
		b.network.Restart()
		b.start()
		Eventually(func() int { return b.calls.count(commitCall) }).Should(BeNumerically(">", commits))
		committed(na)
		Expect(b.hooks.preparedCount(na.UID)).To(Equal(1))
		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(na), na) }).ShouldNot(Succeed())
		Expect(b.calls.count(withdrawCall)).To(BeNumerically(">", 0))
		Expect(b.hooks.releasedOnce(na.UID)).To(BeTrue())
	})
})
