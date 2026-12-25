// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the epoch of a lost host", func() {
	running := func(name string) {
		GinkgoHelper()
		asBroker(name, runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
	}
	open := func(g Gomega, m *computev1alpha1.Machine) {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		g.Expect(got.Status.Epoch).To(Equal(int64(1)))
		g.Expect(got.Status.Release).To(BeNil())
		noFence(g, "web.e1")
	}
	// silentCell has web.e1 in a cell that never connected.
	silentCell := func() *computev1alpha1.ComputeCell {
		GinkgoHelper()
		cc := testenv.CreateCell(ctx, k8sClient, "silent-"+ns.Name, nil, hostRange())
		placeOn("web.e1", cc)
		return cc
	}

	It("is closed first, so that the host is told to let go also while the Fence is open", func() {
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))
		m := newMachine("small")
		holdGrant("web.e1.eth0")
		requestRecovery("web.e1")
		closed := func(g Gomega) {
			g.Expect(releaseOf(g, m).Reason).To(Equal(computev1alpha1.ReleaseReasonHostLost))
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete)).To(BeFalse())
			grant := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), grant)).To(Succeed())
			g.Expect(grant.DeletionTimestamp).NotTo(BeNil(), "by its deletion a host that is back learns of it")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
		Eventually(closed).Should(Succeed())

		By("the host coming back: there is no way back to that epoch")
		inst := &runtimev1alpha1.MachineInstance{}
		if err := k8sClient.Get(ctx, key("web.e1"), inst); err == nil {
			running("web.e1")
		} else {
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}
		Consistently(closed).WithTimeout(2 * time.Second).Should(Succeed())

		network.ReleaseFence(key("web.e1"))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
	})

	It("is not ended on the report of a cell that is not connected, which may be old, until it is", func() {
		m := newMachine("small")
		cc := silentCell()
		requestRecovery("web.e1")
		waits := func(g Gomega) {
			open(g, m)
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFencing))
			g.Expect(c.Message).To(And(ContainSubstring("cell "+cc.Name+" to be connected"), ContainSubstring(computev1alpha1.AnnotationRecover+"=1")))
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		testenv.RegisterCell(ctx, k8sClient, cc, "identity-"+cc.Name)
		testenv.StartCellHeartbeat(ctx, k8sClient, cc.Name, "identity-"+cc.Name, 5)
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("goes on if its host turns out to be back once the cell is connected", func() {
		m := newMachine("small")
		silentCell()
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonFencing)) }).Should(Succeed())
		running("web.e1")
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonRecovered)) }).Should(Succeed())
		Consistently(func(g Gomega) { open(g, m) }).WithTimeout(2 * time.Second).Should(Succeed())
	})

	// Security review of delegation, finding 2.
	DescribeTable("is ended by the operator's order without a word of the cell", func(status func() *runtimeac.MachineInstanceStatusApplyConfiguration) {
		m := newMachine("small")
		silentCell()
		keepsGrants("web.e1")
		asBroker("web.e1", status().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonHostLost).WithMessage("the host is lost").WithLastTransitionTime(metav1.Now())))
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	},
		Entry("which names a host that central does not know", func() *runtimeac.MachineInstanceStatusApplyConfiguration {
			return runtimeac.MachineInstanceStatus().WithHost("nobody-knows").WithHostAddresses(hostAddress)
		}),
		Entry("which never said which host it was", runtimeac.MachineInstanceStatus),
	)

	It("needs only the operator's word for the cell once that is Lost", func() {
		m := newMachine("small")
		cc := silentCell()
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonFencing)) }).Should(Succeed())
		loss := "loss-" + ns.Name
		testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion)) }).Should(Succeed())
		open(Default, m)
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.CellLost).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	DescribeTable("is cut off also when the Machine is to go away or move",
		func(ask func(m *computev1alpha1.Machine), done func(m *computev1alpha1.Machine)) {
			m := newMachine("small")
			holdGrant("web.e1.eth0")
			requestRecovery("web.e1")
			ask(m)
			done(m)
		},
		Entry("its deletion", func(m *computev1alpha1.Machine) {
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		}, func(m *computev1alpha1.Machine) {
			Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
		}),
		Entry("a move to another cell", func(m *computev1alpha1.Machine) {
			to := testenv.CreateCell(ctx, k8sClient, "to-"+ns.Name, nil, otherRange())
			annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeOffline), computev1alpha1.AnnotationMigrateCell: to.Name})
		}, func(m *computev1alpha1.Machine) {
			Eventually(func(g Gomega) {
				g.Expect(epochOf(g, m)).To(BeNumerically(">", 1))
				g.Expect(fenceOf(g, "web.e1").Spec.HostExclusionRequired).To(BeTrue())
			}).Should(Succeed())
		}),
	)

	It("has its open Fence say so if the host was alive before, and what an enforcer did before does not count", func() {
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))
		m := newMachine("small")
		running("web.e1")
		annotate(m, "1")
		Eventually(func() bool { return network.Holds(key("web.e1")) }).Should(BeTrue(), "the call for the Fence as it is before the loss is under way")
		Expect(fenceOf(Default, "web.e1").Spec.HostExclusionRequired).To(BeFalse())
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Generation).To(Equal(int64(2)))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(f.Spec.Network.UpToEpoch).To(Equal(int64(1)))
		}).Should(Succeed())
		network.ReleaseFence(key("web.e1"))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Expect(runtimev1alpha1.EnforcerStatus(fenceOf(Default, "web.e1"), network.Plugin)).To(HaveValue(HaveField("ObservedGeneration", int64(2))))
		calls := 0
		for _, r := range network.Fenced() {
			if r.GetSubject().GetMachineId() == string(m.UID) {
				calls++
			}
		}
		Expect(calls).To(BeNumerically(">=", 2), "the held call was answered for the older spec, and the network was asked again")
	})

	It("stays while the cell holds the recovery back, which the Machine says, but not against the operator's word", func() {
		m := newMachine("small")
		heldBack("web.e1")
		waits := func(g Gomega) {
			open(g, m)
			c := recoveryOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonHostsLost))
			g.Expect(c.Message).To(And(ContainSubstring("3 of the cell's 4 hosts"), ContainSubstring(computev1alpha1.AnnotationReschedule)))
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue(), "the host is lost, whether or not the cell asks for the recovery")
			g.Expect(f.Spec.HostAddresses).To(ConsistOf(hostAddress))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("is waited for also if central never learned which host it was", func() {
		network.Backend.FailCall("Fence", "", status.Error(codes.Unavailable, "down"))
		DeferCleanup(func() { network.Backend.FailCall("Fence", "", nil) })
		m := newMachine("small")
		atHome()
		annotate(m, "1")
		Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.HostExclusionRequired).To(BeFalse()) }).Should(Succeed())
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonHostLost).WithMessage("the host is lost").WithLastTransitionTime(metav1.Now())))
		Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.HostExclusionRequired).To(BeTrue()) }).Should(Succeed())
	})

	It("needs no word of the operator of its own where the network cannot cut it off, once the whole cell is vouched for", func() {
		m := newMachine("small") // whose class requires host fencing
		placeAtHome("web.e1")
		networkCutsOffNoHost()
		requestRecoveryOn("web.e1", host(1))
		Eventually(func(g Gomega) {
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonHostFencingUnavailable))
		}).Should(Succeed())
		open(Default, m)
		loss := "loss-" + ns.Name
		testenv.DeclareCellLost(ctx, k8sClient, atHome(), loss, time.Now().Add(time.Second))
		testenv.AnnotateCell(ctx, k8sClient, atHome(), computev1alpha1.AnnotationExclusionConfirmed, loss)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.CellLost).To(BeTrue())
			g.Expect(f.Annotations).NotTo(HaveKey(runtimev1alpha1.AnnotationHostExclusionConfirmed))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})
})
