// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	fenceCall   = networkruntimev1alpha1.NetworkRuntime_Fence_FullMethodName
	unfenceCall = networkruntimev1alpha1.NetworkRuntime_Unfence_FullMethodName
)

var _ = Describe("fences", func() {
	// newFence creates, as the lifecycle controller would, the Fence of
	// Machine web's epoch, fencing eth0 and eth1 up to it.
	newFence := func(ns string, epoch int64, reason runtimev1alpha1.FenceReason, addresses []string, enforcers ...string) *runtimev1alpha1.Fence {
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("web.e%d", epoch), Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: "m-web", runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch),
			}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef:    runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:         epoch,
				Reason:        reason,
				Network:       &runtimev1alpha1.FenceNetwork{MachineUID: "m-web", UpToEpoch: epoch, Interfaces: []string{"eth0", "eth1"}},
				Enforcers:     enforcers,
				HostAddresses: addresses,
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		DeferCleanup(func() {
			Eventually(func(g Gomega) {
				if err := central.Get(ctx, client.ObjectKeyFromObject(f), f); err == nil && controllerutil.RemoveFinalizer(f, lifecycle.FinalizerRelease) {
					g.Expect(central.Update(ctx, f)).To(Succeed())
				}
			}).Should(Succeed())
		})
		return f
	}
	entryOf := func(g Gomega, f *runtimev1alpha1.Fence, name string) *runtimev1alpha1.FenceEnforcerStatus {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
		return runtimev1alpha1.EnforcerStatus(f, name)
	}
	enforced := func(f *runtimev1alpha1.Fence, name string) {
		Eventually(func(g Gomega) {
			e := entryOf(g, f, name)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
	}
	// complete holds f and marks it Complete, as the lifecycle controller does.
	complete := func(f *runtimev1alpha1.Fence) {
		hold := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithFinalizers(lifecycle.FinalizerRelease)
		Expect(central.Apply(ctx, hold, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())
		done := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithConditions(
			metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonEnforced).WithMessage("every enforcer enforced the fence").WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, done, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())
	}
	// letGo drops f's hold, as the lifecycle controller does once the
	// Machine moved past the epoch and nothing f covers is left.
	letGo := func(f *runtimev1alpha1.Fence) {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			controllerutil.RemoveFinalizer(f, lifecycle.FinalizerRelease)
			g.Expect(central.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
	}
	commitAt := func(b *backend, id, iface string, epoch int64) error {
		_, err := b.raw.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface}, Epoch: epoch,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Node: "vtep-z", Mac: "02:00:00:00:00:ff",
		})
		return err
	}

	It("fences each interface up to the Fence's epoch with its host addresses, and reports Enforced under its own manager", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1", "fd00:10::1"}, b.plugin, "volumepool/vpool-a")

		enforced(f, b.plugin)
		Expect(f.Status.Enforcers).To(HaveLen(1), "it reports its own entry only")
		Expect(f.ManagedFields).To(ContainElement(SatisfyAll(
			HaveField("Manager", runtimev1alpha1.FenceEnforcerFieldManager(b.plugin)), HaveField("Subresource", "status"))))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(eristatus.Reason(commitAt(b, "zombie-"+iface, iface, 3))).To(Equal(eristatus.ReasonFenced), "a commit at the fenced epoch on %s", iface)
			Expect(commitAt(b, "next-"+iface, iface, 4)).To(Succeed(), "the next epoch is above the fence")
			Expect(b.network.FencedHostAddresses(&corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface})).To(Equal([]string{"10.0.0.1", "fd00:10::1"}))
		}
		fence := b.calls.requests(fenceCall)[0].(*networkruntimev1alpha1.FenceRequest)
		Expect(fence.GetReason()).To(Equal("HostLost"))
	})

	It("gives no address to a backend that does not declare address-fencing, and fences its interfaces all the same", func() {
		b := newBackend()
		delete(b.network.Capabilities, capability.AddressFencing)
		ns := newNamespace()
		b.start()
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1"}, b.plugin)
		enforced(f, b.plugin)
		Expect(f.Spec.HostAddresses).To(HaveLen(1))
		for _, r := range b.calls.requests(fenceCall) {
			Expect(r.(*networkruntimev1alpha1.FenceRequest).GetHostAddresses()).To(BeEmpty())
		}
		Expect(eristatus.Reason(commitAt(b, "zombie", "eth0", 3))).To(Equal(eristatus.ReasonFenced))
	})

	It("leaves alone a Fence that does not name it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		f := newFence(ns, 1, runtimev1alpha1.FenceReasonManual, nil, "other-class")
		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, b.plugin)).To(BeNil())
			g.Expect(b.calls.count(fenceCall)).To(BeZero())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("reports Failed while the backend refuses, and Enforced once it accepts", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(fenceCall, status.Error(codes.InvalidArgument, "fence refused"))
		b.start()
		f := newFence(ns, 1, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		Eventually(func(g Gomega) {
			e := entryOf(g, f, b.plugin)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			g.Expect(e.Message).To(ContainSubstring("fence refused"))
		}).Should(Succeed())
		b.calls.failWith(fenceCall, nil)
		enforced(f, b.plugin)
	})

	It("unfences each interface once the lifecycle controller let the Fence go, and not while another Fence of the Machine stands", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		first := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(first, b.plugin)
		complete(first)
		Consistently(func() int { return b.calls.count(unfenceCall) }).WithTimeout(2*time.Second).Should(BeZero(), "a held Fence stays")

		second := newFence(ns, 4, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(second, b.plugin)
		letGo(first)
		Consistently(func() int { return b.calls.count(unfenceCall) }).WithTimeout(2*time.Second).Should(BeZero(),
			"the Machine's later Fence still stands: the subject's watermark is its")
		Expect(eristatus.Reason(commitAt(b, "zombie", "eth0", 4))).To(Equal(eristatus.ReasonFenced))

		complete(second)
		letGo(second)
		Eventually(func() int { return b.calls.count(unfenceCall) }).Should(BeNumerically(">=", 2))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(commitAt(b, "after-"+iface, iface, 4)).To(Succeed(), "the fence on %s is lifted", iface)
		}
	})

	It("never lets an Unfence lift a Fence of the same Machine that arrives while it runs", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		first := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(first, b.plugin)
		complete(first)

		By("letting the first Fence go while the backend holds its Unfence")
		b.calls.hang(unfenceCall)
		DeferCleanup(b.calls.unhang, unfenceCall)
		letGo(first)
		Eventually(func() int { return b.calls.count(unfenceCall) }).Should(BeNumerically(">=", 1))

		By("a second Fence of the Machine arriving meanwhile")
		second := newFence(ns, 4, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		Consistently(func(g Gomega) { g.Expect(entryOf(g, second, b.plugin)).To(BeNil()) }).WithTimeout(2*time.Second).Should(Succeed(),
			"the second Fence waits for the Unfence of its Machine")
		b.calls.unhang(unfenceCall)
		enforced(second, b.plugin)
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(eristatus.Reason(commitAt(b, "zombie-"+iface, iface, 4))).To(Equal(eristatus.ReasonFenced), "the second Fence stands on %s", iface)
		}
	})

	It("unfences a deleted Fence, unless another Fence of the Machine stands", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		first := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(first, b.plugin)
		second := newFence(ns, 4, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(second, b.plugin)

		Expect(central.Delete(ctx, first)).To(Succeed())
		Consistently(func() int { return b.calls.count(unfenceCall) }).WithTimeout(2*time.Second).Should(BeZero(),
			"the second Fence still stands")

		Expect(central.Delete(ctx, second)).To(Succeed())
		Eventually(func() int { return b.calls.count(unfenceCall) }).Should(BeNumerically(">=", 2))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(commitAt(b, "after-"+iface, iface, 4)).To(Succeed(), "the fence on %s is lifted once the Machine's Fences are gone", iface)
		}
	})
})
