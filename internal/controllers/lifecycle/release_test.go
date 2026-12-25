// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// An epoch whose machine ended on a host that is alive is released: its host
// lets go of what it had, and nothing is fenced (M5 contracts 13.8, 13.15).
var _ = Describe("lifecycle controller: a machine that ended on a host that is alive", func() {
	// terminated has the machine web.e<n> end on host(1), for reason.
	terminated := func(name, reason string) { requestRecoveryFor(name, host(1), reason, hostAddress) }

	DescribeTable("releases the epoch, says which host it waits for, and advances once that let go",
		func(reason string, want computev1alpha1.MachineReleaseReason) {
			m := newMachine("small")
			holdGrant("web.e1.eth0")
			terminated("web.e1", reason)
			Eventually(func(g Gomega) {
				g.Expect(releaseOf(g, m).Reason).To(Equal(want))
				c := recoveryOf(g, m)
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReleasing))
				g.Expect(c.Message).To(ContainSubstring("waiting for host " + host(1) + " to let go of interface eth0"))
			}).Should(Succeed())
			Consistently(func(g Gomega) {
				noFence(g, "web.e1")
				g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			}).WithTimeout(2 * time.Second).Should(Succeed())

			letGrantGo("web.e1.eth0")
			Eventually(func(g Gomega) {
				got := &computev1alpha1.Machine{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				g.Expect(got.Status.Epoch).To(Equal(int64(2)))
				g.Expect(got.Status.Release).To(BeNil(), "the next epoch is not released")
				g.Expect(got.Status.LastRecovery).NotTo(BeNil())
			}).Should(Succeed())
			noFence(Default, "web.e1")
			gone("web.e1", &runtimev1alpha1.MachineInstance{})
			Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
			runs("web.e2")
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		},
		Entry("its machine terminated", runtimev1alpha1.ReasonTerminated, computev1alpha1.ReleaseReasonTerminated),
		Entry("its host answered another binding", runtimev1alpha1.ReasonBindingChanged, computev1alpha1.ReleaseReasonBindingChanged),
	)

	// The runtime kills a VMM whose guest or storage does not answer a power off,
	// and does not start the machine again.
	It("starts a Machine at the next epoch, whatever its policy, that is powered on after its power off had it killed", func() {
		m := newMachine("manual")
		source("web.e1")
		power := func(p computev1alpha1.Power) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				got := &computev1alpha1.Machine{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				got.Spec.Power = p
				g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
			}).Should(Succeed())
		}
		staysOff := func() {
			GinkgoHelper()
			Consistently(func(g Gomega) {
				inst := &runtimev1alpha1.MachineInstance{}
				g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
				g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
				g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			}).WithTimeout(2 * time.Second).Should(Succeed())
		}
		power(computev1alpha1.PowerOff)
		toldToStop("web.e1")

		By("powering it on again while its host only says Pending: the machine may be about to end")
		source("web.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStatePending })
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStatePending))
		}).Should(Succeed())
		power(computev1alpha1.PowerOn)
		staysOff()

		By("the stop ending with the machine killed")
		holdGrant("web.e1.eth0")
		source("web.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateTerminated })
		Eventually(func(g Gomega) {
			g.Expect(releaseOf(g, m).Reason).To(Equal(computev1alpha1.ReleaseReasonTerminated))
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonReleasing))
		}).Should(Succeed())
		letGrantGo("web.e1.eth0")
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOn))
		}).Should(Succeed())
		noFence(Default, "web.e1")
	})

	It("powers a Machine that stopped on again on its host, at the same epoch", func() {
		m := newMachine("small")
		source("web.e1")
		power := func(p computev1alpha1.Power) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				got := &computev1alpha1.Machine{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				got.Spec.Power = p
				g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
			}).Should(Succeed())
		}
		power(computev1alpha1.PowerOff)
		stops("web.e1")
		power(computev1alpha1.PowerOn)
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOn))
		}).Should(Succeed())
		Expect(epochOf(Default, m)).To(Equal(int64(1)))
	})

	It("backs off when the next epoch ends at once too", func() {
		m := newMachine("small")
		terminated("web.e1", runtimev1alpha1.ReasonTerminated)
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		terminated("web.e2", runtimev1alpha1.ReasonTerminated)
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBackingOff))
			g.Expect(c.Message).To(ContainSubstring("epoch 2 is released (Terminated)"))
		}).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(3))) }).Should(Succeed())
	})

	DescribeTable("does nothing to the epoch when its policy leaves it to the operator, whose order fences it",
		func(class string) {
			m := newMachine(class)
			terminated("web.e1", runtimev1alpha1.ReasonTerminated)
			Eventually(func(g Gomega) {
				c := recoveryOf(g, m)
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
				g.Expect(c.Message).To(ContainSubstring("Terminated"))
			}).Should(Succeed())
			Consistently(func(g Gomega) {
				noFence(g, "web.e1")
				got := &computev1alpha1.Machine{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				g.Expect(got.Status.Release).To(BeNil())
			}).WithTimeout(2 * time.Second).Should(Succeed())
			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
				g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "the host is alive")
				g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			}).Should(Succeed())
		},
		Entry("Wait", "careful"),
		Entry("Manual", "manual"),
	)

	It("starts a Machine from its volumes that a live migration left without its memory, whatever its policy", func() {
		m := newMachine("manual")
		holdGrant("web.e1.eth0")
		terminated("web.e1", runtimev1alpha1.ReasonMemoryDropped)
		Eventually(func(g Gomega) {
			g.Expect(releaseOf(g, m).Reason).To(Equal(computev1alpha1.ReleaseReasonMemoryDropped))
			g.Expect(recoveryOf(g, m).Message).To(ContainSubstring("starts from its volumes, whatever its recovery policy is"))
		}).Should(Succeed())
		letGrantGo("web.e1.eth0")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("fences the released epoch once its host is lost, and advances", func() {
		m := newMachine("small")
		holdGrant("web.e1.eth0")
		terminated("web.e1", runtimev1alpha1.ReasonMemoryDropped)
		Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{hostAddress}))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
	})

	// The cell's word replaces the request (hostwatch.Reconciler).
	It("goes on with the release of an epoch whose host is lost with too many others, and fences only on the operator's order", func() {
		m := newMachine("small")
		holdGrant("web.e1.eth0")
		terminated("web.e1", runtimev1alpha1.ReasonTerminated)
		Eventually(func(g Gomega) { g.Expect(releaseOf(g, m)).NotTo(BeNil()) }).Should(Succeed())
		heldBack("web.e1")
		waits := func(g Gomega) {
			g.Expect(releaseOf(g, m).Reason).To(Equal(computev1alpha1.ReleaseReasonTerminated))
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReleasing))
			g.Expect(c.Message).To(And(ContainSubstring(host(1)+", which is lost"), ContainSubstring(computev1alpha1.AnnotationRecover+"=1")))
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			noFence(g, "web.e1")
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.LostHosts).NotTo(BeEmpty())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("fences a released epoch on the operator's order, and so lets go of the grants being deleted", func() {
		m := newMachine("small")
		holdGrant("web.e1.eth0")
		terminated("web.e1", runtimev1alpha1.ReasonTerminated)
		Eventually(func(g Gomega) {
			g.Expect(recoveryOf(g, m).Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
		}).Should(Succeed())
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.Network).To(HaveValue(HaveField("Interfaces", ConsistOf("eth0"))))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
	})
})

// The recover annotation is the one order for everything of a Machine that its
// host does not let go of (M5 contracts 13.15.4).
var _ = Describe("lifecycle controller: a grant whose host does not let go", func() {
	It("is cut off by the recovery of the whole Machine, though it was taken from its spec", func() {
		m := newMachineNamed("web", "small", func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}})
		})
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth1"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		holdGrant("web.e1.eth1")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Spec.Interfaces = got.Spec.Interfaces[:1]
			g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth1"), na)).To(Succeed())
			g.Expect(na.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Network).To(HaveValue(HaveField("Interfaces", ConsistOf("eth0", "eth1"))))
		}).Should(Succeed())
		gone("web.e1.eth1", &runtimev1alpha1.NetworkAttachment{})
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("is cut off too when it is left of an epoch below: of a live migration's source", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://t", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")
		holdGrant("web.e1.eth0")
		source("web.e1", migrating("fake://t", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		runs("web.e2")
		expectMigration(m, computev1alpha1.ReasonSucceeded, "")
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())

		annotate(m, "2")
		gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
		gone("web.e1", &runtimev1alpha1.MachineInstance{})
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e2"))).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
		}).Should(Succeed())
	})
})

// A host of an earlier epoch, lost, whose instance is still there.
var _ = Describe("lifecycle controller: the hosts a Fence cuts off", func() {
	// keeps holds the grant name as a provider that did not let go of it yet does,
	// which no Fence stands in for: nothing here drops this finalizer.
	keeps := func(name string) {
		GinkgoHelper()
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key(name), na)).To(Succeed())
		Expect(k8sClient.Apply(ctx, runtimeac.NetworkAttachment(name, na.Namespace).WithUID(na.UID).WithFinalizers("test.ectobase.dev/hold"),
			client.FieldOwner("test-hold"), client.ForceOwnership)).To(Succeed())
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Patch(ctx, na, client.RawPatch(types.JSONPatchType,
				[]byte(`[{"op":"remove","path":"/metadata/finalizers"}]`))))).To(Succeed())
		})
	}
	// stillLost expects the instance name still there, its host shown lost.
	stillLost := func(name string) {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		Expect(lifecycle.HostLossRequested(inst)).To(BeTrue())
	}

	It("leaves out the one that an earlier Fence cut off: it may have rejoined, and run others", func() {
		m := newMachine("small")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		keeps("web.e1.eth0")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
			g.Expect(fenceOf(g, "web.e1").Spec.HostAddresses).To(Equal([]string{hostAddress}))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			g.Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Succeed())
		}).Should(Succeed())
		runs("web.e2")
		stillLost("web.e1")

		annotate(m, "2")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e2")
			g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "host-1 was cut off by the first Fence")
			g.Expect(f.Spec.HostExclusionRequired).To(BeFalse())
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
		}).Should(Succeed())
	})

	It("names a live migration's source lost before it let go, which nothing cut off yet", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://t", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")
		holdGrant("web.e1.eth0")
		source("web.e1", migrating("fake://t", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		runs("web.e2")
		expectMigration(m, computev1alpha1.ReasonSucceeded, "")
		requestRecovery("web.e1")
		stillLost("web.e1")

		annotate(m, "2")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e2")
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{hostAddress}))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
		}).Should(Succeed())
	})
})

var _ = Describe("lifecycle controller: a deleted Machine", func() {
	// notReleased checks for a while that m waits for its guest to stop.
	notReleased := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonStopping))
			g.Expect(c.Message).To(ContainSubstring("stopping its guest on host " + host(1)))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Release).To(BeNil())
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.DeletionTimestamp).To(BeNil())
		}).WithTimeout(2 * time.Second).Should(Succeed())
	}

	It("lets its guest stop before its epoch ends, and does not take an earlier stop for that", func() {
		m := newMachine("small")
		source("web.e1")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		before := inst.Spec
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		toldToStop("web.e1")
		notReleased(m)
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		before.Power = runtimev1alpha1.PowerOff
		Expect(inst.Spec).To(Equal(before), "nothing else of the instance changes")

		By("a stop reported at an earlier generation")
		source("web.e1", func(r *reflection) {
			r.state = runtimev1alpha1.InstanceStateStopped
			r.conditions = append(r.conditions, readyNow("web.e1").WithObservedGeneration(inst.Generation-1))
		})
		notReleased(m)

		By("the stop itself")
		stops("web.e1")
		gone("web", &computev1alpha1.Machine{})
		gone("web.e1", &runtimev1alpha1.MachineInstance{})
		noFence(Default, "web.e1")
	})

	DescribeTable("does not wait for a guest that nobody stops",
		func(why func(m *computev1alpha1.Machine)) {
			m := newMachine("small")
			source("web.e1")
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			notReleased(m)
			why(m)
			gone("web", &computev1alpha1.Machine{})
			gone("web.e1", &runtimev1alpha1.MachineInstance{})
		},
		Entry("its host is lost", func(*computev1alpha1.Machine) {
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			source("web.e1", func(r *reflection) {
				r.conditions = append(r.conditions, metav1ac.Condition().WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
					WithReason(runtimev1alpha1.ReasonHostLost).WithMessage("test").WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()))
			})
		}),
		Entry("the operator gives up on its host", func(m *computev1alpha1.Machine) { annotate(m, "1") }),
		Entry("its host had the epoch refused", func(*computev1alpha1.Machine) {
			source("web.e1", func(r *reflection) {
				r.conditions = append(r.conditions, readyNow("web.e1").WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonSuperseded))
			})
		}),
		Entry("its instance is deleted too", func(*computev1alpha1.Machine) {
			Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		}),
	)

	It("waits while its host only says Pending, and goes once the machine was killed", func() {
		m := newMachine("manual")
		source("web.e1")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		toldToStop("web.e1")
		source("web.e1", func(r *reflection) {
			r.state = runtimev1alpha1.InstanceStatePending
			r.conditions = append(r.conditions, readyNow("web.e1").WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonPending))
		})
		notReleased(m)
		source("web.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateTerminated })
		gone("web", &computev1alpha1.Machine{})
		noFence(Default, "web.e1")
	})

	It("goes at once when nothing was ever started for it", func() {
		m := newMachine("small")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		gone("web", &computev1alpha1.Machine{})
		noFence(Default, "web.e1")
	})

	It("goes once its host let go, without a Fence", func() {
		m := newMachine("small")
		source("web.e1")
		holdGrant("web.e1.eth0")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		stops("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(releaseOf(g, m).Reason).To(Equal(computev1alpha1.ReleaseReasonDeleted))
			g.Expect(recoveryOf(g, m).Message).To(ContainSubstring("waiting for host " + host(1) + " to let go of interface eth0"))
		}).Should(Succeed())
		Consistently(func(g Gomega) { noFence(g, "web.e1"); epochOf(g, m) }).WithTimeout(2 * time.Second).Should(Succeed())
		letGrantGo("web.e1.eth0")
		gone("web", &computev1alpha1.Machine{})
		gone("web.e1", &runtimev1alpha1.MachineInstance{})
	})

	// With Manual, the loss of its host alone fences nothing (13.14.3, see "a lost
	// host's generation").
	DescribeTable("is fenced when its host never lets go",
		func(class string, act func(*computev1alpha1.Machine), reason runtimev1alpha1.FenceReason) {
			m := newMachine(class)
			source("web.e1")
			holdGrant("web.e1.eth0")
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			stops("web.e1")
			Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())
			network.HoldFence(key("web.e1"))
			act(m)
			Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(reason)) }).Should(Succeed())
			network.ReleaseFence(key("web.e1"))
			gone("web", &computev1alpha1.Machine{})
			gone("web.e1", &runtimev1alpha1.MachineInstance{})
			gone("web.e1.eth0", &runtimev1alpha1.NetworkAttachment{})
		},
		Entry("the host is lost", "careful", func(*computev1alpha1.Machine) { requestRecovery("web.e1") }, runtimev1alpha1.FenceReasonHostLost),
		Entry("the operator gives up on it", "manual", func(m *computev1alpha1.Machine) { annotate(m, "1") }, runtimev1alpha1.FenceReasonManual),
	)
})
