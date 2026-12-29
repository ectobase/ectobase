// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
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

const fenceCall = networkruntimev1alpha1.NetworkRuntime_Fence_FullMethodName

var _ = Describe("fences", func() {
	// fenceOf is the Fence the lifecycle controller would create of Machine
	// web's epoch, of eth0 and eth1 up to it.
	fenceOf := func(ns string, epoch int64, reason runtimev1alpha1.FenceReason, enforcers ...string) *runtimev1alpha1.Fence {
		return &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, epoch), Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: "m-web", runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch),
			}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:      epoch,
				Reason:     reason,
				Network:    &runtimev1alpha1.FenceNetwork{MachineUID: "m-web", Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: enforcers[0], Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: epoch}, {Name: "eth1", UpToEpoch: epoch}}}}},
				Enforcers:  enforcers,

				HostExclusionRequired: reason == runtimev1alpha1.FenceReasonHostLost,
			},
		}
	}
	create := func(f *runtimev1alpha1.Fence) *runtimev1alpha1.Fence {
		GinkgoHelper()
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
	newFence := func(ns string, epoch int64, reason runtimev1alpha1.FenceReason, enforcers ...string) *runtimev1alpha1.Fence {
		GinkgoHelper()
		return create(fenceOf(ns, epoch, reason, enforcers...))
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
	// delegateAt asks the backend for web's iface from epoch on, as the next assignment
	// would.
	delegateAt := func(b *backend, iface string, epoch int64) error {
		_, err := b.raw.Delegate(ctx, &networkruntimev1alpha1.DelegateRequest{
			Subject: &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface},
			Delegation: &corev1alpha1.Delegation{AssignmentUid: "next", CellUid: "cell-9", BaseEpoch: epoch, UpToEpoch: epoch + runtimev1alpha1.DelegatedEpochs,
				BaseAttachmentId: "next-" + iface, Context: []byte("ctx")},
		})
		return err
	}
	It("fences each interface up to the Fence's epoch, cuts the lost host off, and reports Enforced under its own manager", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		b.newGrants(ns, "web", 3, false, 2)
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, b.plugin, "volumepool/vpool-a")

		enforced(f, b.plugin)
		Expect(f.Status.Enforcers).To(HaveLen(1), "it reports its own entry only")
		Expect(runtimev1alpha1.BlockOf(f, b.plugin)).To(Equal(runtimev1alpha1.FenceBlockLifted), "a network has no block beside the epoch")
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(ContainSubstring("its interfaces were cut off from the network, on whatever host"))
		Expect(f.ManagedFields).To(ContainElement(SatisfyAll(
			HaveField("Manager", runtimev1alpha1.FenceEnforcerFieldManager(b.plugin)), HaveField("Subresource", "status"))))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(eristatus.Reason(delegateAt(b, iface, 3))).To(Equal(eristatus.ReasonFenced), "the fenced epoch on %s", iface)
			Expect(delegateAt(b, iface, 4)).To(Succeed(), "the next epoch is above the fence")
		}
		fence := b.calls.requests(fenceCall)[0].(*networkruntimev1alpha1.FenceRequest)
		Expect(fence.GetReason()).To(Equal("HostLost"))
	})

	// stillFenced checks that the backend fenced the interfaces all the same.
	stillFenced := func(b *backend) {
		GinkgoHelper()
		Expect(b.calls.count(fenceCall)).To(BeNumerically(">", 0))
		Expect(eristatus.Reason(delegateAt(b, "eth0", 3))).To(Equal(eristatus.ReasonFenced))
	}

	DescribeTable("cuts the interfaces off on whatever host, and waits for nobody's word about that host",
		func(change func(*runtimev1alpha1.FenceSpec)) {
			b := newBackend()
			ns := newNamespace()
			b.start()
			b.newGrants(ns, "web", 3, false, 1)
			f := fenceOf(ns, 3, runtimev1alpha1.FenceReasonManual, b.plugin)
			change(&f.Spec)
			enforced(create(f), b.plugin)
			Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(ContainSubstring("its interfaces were cut off from the network, on whatever host"))
			stillFenced(b)
		},
		Entry("an operator's order", func(*runtimev1alpha1.FenceSpec) {}),
		Entry("one for a lost host", func(s *runtimev1alpha1.FenceSpec) {
			s.HostExclusionRequired, s.HostAddresses = true, []string{"192.0.2.7"}
		}),
		Entry("a living host that did not let go in time", func(s *runtimev1alpha1.FenceSpec) {
			s.Reason, s.HostExclusionRequired = runtimev1alpha1.FenceReasonReleaseUnsure, true
		}),
		Entry("a lost cell", func(s *runtimev1alpha1.FenceSpec) { s.Reason = runtimev1alpha1.FenceReasonCellLost }),
	)

	It("enforces nothing with a backend that cannot cut off a lost host, whose NetworkPlugin says why, until it can", func() {
		b := newBackend()
		b.network.SetCapability(capability.SubjectFencing, "")
		ns := newNamespace()
		b.start()
		b.newGrants(ns, "web", 3, false, 2)
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, b.plugin)
		refused := func(g Gomega) {
			p := &networkingv1alpha1.NetworkPlugin{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, p)).To(Succeed())
			g.Expect(meta.FindStatusCondition(p.Status.Conditions, networkingv1alpha1.ConditionNetworkPluginReady)).To(HaveValue(SatisfyAll(
				HaveField("Status", metav1.ConditionFalse), HaveField("Message", And(ContainSubstring(capability.SubjectFencing), ContainSubstring("cannot cut off a lost host"))))))
			g.Expect(entryOf(g, f, b.plugin)).To(BeNil())
		}
		Eventually(refused).Should(Succeed())
		Consistently(refused).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(b.calls.requests(fenceCall)).To(BeEmpty())

		By("the backend declaring it")
		b.network.SetCapability(capability.SubjectFencing, "true")
		enforced(f, b.plugin)
	})

	It("leaves alone a Fence that does not name it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		f := newFence(ns, 1, runtimev1alpha1.FenceReasonManual, "other-class")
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
		f := newFence(ns, 1, runtimev1alpha1.FenceReasonManual, b.plugin)
		Eventually(func(g Gomega) {
			e := entryOf(g, f, b.plugin)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			g.Expect(e.Message).To(ContainSubstring("fence refused"))
		}).Should(Succeed())
		b.calls.failWith(fenceCall, nil)
		enforced(f, b.plugin)
	})

	It("never fences again for a Complete Fence, and what it cut off stays so once the Fence is let go and deleted", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, b.plugin)
		enforced(f, b.plugin)
		complete(f)
		calls := b.calls.count(fenceCall)

		Expect(central.Delete(ctx, f)).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, b.plugin).ObservedGeneration).To(BeNumerically("<", f.Generation), "the deletion raised the number")
			g.Expect(b.calls.count(fenceCall)).To(Equal(calls))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		letGo(f)
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(f), f) }).Should(Satisfy(isNotFound))
		Consistently(func() int { return b.calls.count(fenceCall) }).WithTimeout(2 * time.Second).Should(Equal(calls))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(eristatus.Reason(delegateAt(b, iface, 3))).To(Equal(eristatus.ReasonFenced), iface)
			Expect(delegateAt(b, iface, 4)).To(Succeed(), iface)
		}
	})
})
