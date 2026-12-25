// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"context"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// hostwatchHeld keeps the suite's hostwatch from answering, as while central does not
// reach the cell.
var hostwatchHeld atomic.Bool

// watchHosts plays the cells' hostwatch and broker: it answers every open order to end
// a host's generation. The specs order only for hosts that they call lost.
func watchHosts(mgr ctrl.Manager) {
	GinkgoHelper()
	Expect(ctrl.NewControllerManagedBy(mgr).Named("test-hostwatch").For(&runtimev1alpha1.MachineInstance{}).
		Complete(reconcile.Func(func(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
			inst := &runtimev1alpha1.MachineInstance{}
			if err := mgr.GetClient().Get(ctx, req.NamespacedName, inst); err != nil {
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
			ref := hosteligibility.OrderedEnd(inst, inst.Status.HostRef)
			if ref == nil {
				return ctrl.Result{}, nil
			}
			if hostwatchHeld.Load() {
				return ctrl.Result{RequeueAfter: 50 * time.Millisecond}, nil
			}
			err := mgr.GetClient().Status().Apply(ctx, runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).
				WithStatus(runtimeac.MachineInstanceStatus().WithEndedHostGeneration(ref.Generation)), client.FieldOwner("test-hostwatch"), client.ForceOwnership)
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				err = nil // another incarnation, or none
			}
			return ctrl.Result{}, err
		}))).To(Succeed())
}

// M5 contracts, 13.17.12: who orders the end of a lost host's generation, and who
// waits for it.
var _ = Describe("a lost host's generation", func() {
	order := func(g Gomega, name string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		return inst.Labels[runtimev1alpha1.LabelEndHostGeneration]
	}
	lost := func(n int) runtimev1alpha1.HostReference {
		return runtimev1alpha1.HostReference{Name: host(n), UID: types.UID("uid-" + host(n)), Generation: "x"}
	}
	// exclusionOpen: the enforcer answered for the Fence as it grew, and nobody vouched
	// for the host yet, so the next epoch waits.
	exclusionOpen := func(m *computev1alpha1.Machine, enforcer, cause string) {
		GinkgoHelper()
		held := func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Generation).To(Equal(int64(2)))
			g.Expect(runtimev1alpha1.EnforcerStatus(f, enforcer)).To(HaveValue(And(
				HaveField("Phase", runtimev1alpha1.FenceEnforcerFailed), HaveField("ObservedGeneration", int64(2)),
				HaveField("Message", ContainSubstring(cause)))))
			g.Expect(meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete)).To(BeFalse())
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
		Eventually(held).Should(Succeed())
		Consistently(held).WithTimeout(2 * time.Second).Should(Succeed())
	}
	vouch := func() {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed, "powered off")
			g.Expect(k8sClient.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
	}
	nothingOrdered := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		Consistently(func(g Gomega) {
			g.Expect(order(g, "web.e1")).To(BeEmpty())
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())
	}

	It("is ordered to end, and the Fence is made only once it is over, naming the host", func() {
		hostwatchHeld.Store(true)
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(order(g, "web.e1")).To(Equal("x"))
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFencing))
			g.Expect(c.Message).To(ContainSubstring("to end generation x of its lost host " + host(1)))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		hostwatchHeld.Store(false)
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.LostHosts).To(HaveExactElements(lost(1)))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("goes on if the host is back before it was over: the order is taken back, and nobody waits", func() {
		hostwatchHeld.Store(true)
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { g.Expect(order(g, "web.e1")).To(Equal("x")) }).Should(Succeed())
		By("the host's return: its cell takes the request back")
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
		Eventually(func(g Gomega) { g.Expect(order(g, "web.e1")).To(BeEmpty()) }).Should(Succeed())
		nothingOrdered(m)
	})

	It("is named in no Fence that the operator orders if the host is back before it was over", func() {
		hostwatchHeld.Store(true)
		m := newMachine("small")
		requestRecovery("web.e1")
		annotate(m, "1")
		Eventually(func(g Gomega) { g.Expect(order(g, "web.e1")).To(Equal("x")) }).Should(Succeed())
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.LostHosts).To(BeEmpty())
			g.Expect(f.Spec.HostExclusionRequired).To(BeFalse())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	It("needs no answer once the cell is Lost and the operator vouches for it", func() {
		hostwatchHeld.Store(true)
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { g.Expect(order(g, "web.e1")).To(Equal("x")) }).Should(Succeed())
		By("the cell is away, and never answers")
		loss := "loss-" + ns.Name
		testenv.DeclareCellLost(ctx, k8sClient, atHome(), loss, time.Now().Add(time.Second))
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion)) }).Should(Succeed())
		noFence(Default, "web.e1")
		testenv.AnnotateCell(ctx, k8sClient, atHome(), computev1alpha1.AnnotationExclusionConfirmed, loss)
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.CellLost).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})

	DescribeTable("is ordered to end, and waited for, also when the Machine is to go away or move",
		func(ask func(m *computev1alpha1.Machine), done func(m *computev1alpha1.Machine)) {
			hostwatchHeld.Store(true)
			m := newMachine("small")
			holdGrant("web.e1.eth0")
			requestRecovery("web.e1")
			ask(m)
			Eventually(func(g Gomega) { g.Expect(order(g, "web.e1")).To(Equal("x")) }).Should(Succeed())
			Consistently(func(g Gomega) {
				noFence(g, "web.e1")
				g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			}).WithTimeout(2 * time.Second).Should(Succeed())
			hostwatchHeld.Store(false)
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
				g.Expect(fenceOf(g, "web.e1").Spec.LostHosts).To(HaveExactElements(lost(1)))
			}).Should(Succeed())
		}),
	)

	It("is named by a Fence that stands already, once it is lost and over, and what an enforcer did before does not count", func() {
		network.HoldFence(key("web.e1"))
		m := newMachine("small")
		networkCutsOffNoHost()
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
		annotate(m, "1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.LostHosts).To(BeEmpty(), "the host is alive")
			g.Expect(order(g, "web.e1")).To(BeEmpty())
		}).Should(Succeed())
		Eventually(func() bool { return network.Holds(key("web.e1")) }).Should(BeTrue(), "the call for the Fence as it is before the loss is under way")
		By("the host's loss before the network provider could fence it")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.LostHosts).To(HaveExactElements(lost(1)))
			g.Expect(f.Spec.Network.UpToEpoch).To(Equal(int64(1)))
		}).Should(Succeed())
		network.ReleaseFence(key("web.e1"))
		exclusionOpen(m, network.Plugin, noWayToCutOff)
		calls := 0
		for _, r := range network.Fenced() {
			if r.GetSubject().GetMachineId() == string(m.UID) {
				calls++
			}
		}
		Expect(calls).To(BeNumerically(">=", 2), "the held call was answered, for the older spec, and the network was asked again")
		vouch()
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	// The Fence was made for a host that was alive, and says more once that is lost.
	DescribeTable("is waited for by a Fence from before the loss, until the operator vouches for a host that was not cut off",
		func(on func() *testnetwork.Network, cause string) {
			backend, class := on().Backend, on().Plugin
			backend.FailCall("Fence", "", status.Error(codes.Unavailable, "down"))
			DeferCleanup(func() { backend.FailCall("Fence", "", nil) })
			m := newMachineNamed("web", "small", func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.ClassName = class })
			if class == network.Plugin {
				networkCutsOffNoHost()
			}
			_, err := backend.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
				AttachmentId: "restored", Subject: &corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: "eth0"}, Epoch: 1,
				Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-a"),
				Host: &corev1alpha1.HostIncarnation{Name: host(1), Uid: "uid-" + host(1), Generation: "one-that-core-never-learned"},
			})
			Expect(err).NotTo(HaveOccurred())
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.LostHosts).To(BeEmpty(), "the host is alive")
				g.Expect(f.Spec.HostExclusionRequired).To(BeTrue(), "neither network cuts off the interface itself")
			}).Should(Succeed())

			requestRecovery("web.e1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.LostHosts).To(HaveExactElements(lost(1)))
				g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
				g.Expect(f.Spec.HostAddresses).To(BeEmpty())
			}).Should(Succeed())
			backend.FailCall("Fence", "", nil)
			exclusionOpen(m, class, cause)
			vouch()
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		},
		Entry("as the backend has another generation on record", func() *testnetwork.Network { return byName }, "missed it"),
		Entry("as the plugin declares no way to cut off a lost host", func() *testnetwork.Network { return network }, noWayToCutOff),
	)

	It("is waited for although the network confirms what it was asked before the loss", func() {
		m := newMachineNamed("web", "small", func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.ClassName = byName.Plugin })
		_, err := byName.Backend.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "restored-before", Subject: &corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: "eth0"}, Epoch: 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-a"),
			Host: &corev1alpha1.HostIncarnation{Name: host(1), Uid: "uid-" + host(1), Generation: "one-that-core-never-learned"},
		})
		Expect(err).NotTo(HaveOccurred())
		placeAtHome("web.e1")
		byName.HoldFence(key("web.e1"))
		DeferCleanup(byName.ReleaseFence, key("web.e1"))
		annotate(m, "1")
		Eventually(func() bool { return byName.Holds(key("web.e1")) }).Should(BeTrue(), "the call for the Fence as it is before the loss is on its way")

		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Generation).To(Equal(int64(2)))
			g.Expect(f.Spec.LostHosts).To(HaveExactElements(lost(1)))
		}).Should(Succeed())
		byName.ReleaseFence(key("web.e1"))

		exclusionOpen(m, byName.Plugin, "missed it")
		var named []int
		for _, r := range byName.Fenced() {
			if r.GetSubject().GetMachineId() == string(m.UID) {
				named = append(named, len(r.GetLostHosts()))
			}
		}
		Expect(named[:2]).To(Equal([]int{0, 1}), "the older call was answered, and the network was asked again")
	})

	// An earlier epoch was fenced under x while the host was alive, and the host is lost
	// under y now. The network says that it missed the host for as long as it has the
	// earlier attachment, and the Fence names y alone: a Complete Fence cut that epoch
	// off, and the epoch's grant went with it.
	It("waits for no operator over an earlier generation of the same host, only until the network let go of its attachment", func() {
		m := newMachineNamed("web", "small", func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.ClassName = byName.Plugin })
		now := lost(1)
		now.Generation = "y"
		subject := &corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: "eth0"}
		commit := func(id string, epoch int64, generation string) {
			GinkgoHelper()
			_, err := byName.Backend.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
				AttachmentId: ns.Name + id, Subject: subject, Epoch: epoch, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-a"),
				Host: &corev1alpha1.HostIncarnation{Name: now.Name, Uid: string(now.UID), Generation: generation},
			})
			Expect(err).NotTo(HaveOccurred())
		}
		By("epoch 1, fenced while its host is alive under x, on the operator's word that the VM is off")
		commit("-1", 1, "x")
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithState(runtimev1alpha1.InstanceStateRunning))
		annotate(m, "1")
		vouch() // nobody knows of a loss, so the network has no ended generation to cut off
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			g.Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Succeed())
			g.Expect(fenceOf(g, "web.e1").Spec.LostHosts).To(BeEmpty())
		}).Should(Succeed())

		By("epoch 2 on the same host, back under y, and its loss")
		commit("-2", 2, "y")
		asBroker("web.e2", runtimeac.MachineInstanceStatus().WithHost(now.Name).WithHostAddresses(hostAddress).
			WithHostRef(runtimeac.HostReference().WithName(now.Name).WithUID(now.UID).WithGeneration(now.Generation)).
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonHostLost).WithMessage("lost").WithLastTransitionTime(metav1.Now())))
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e2")
			g.Expect(f.Spec.LostHosts).To(HaveExactElements(now))
			g.Expect(runtimev1alpha1.EnforcerStatus(f, byName.Plugin)).To(HaveValue(And(
				HaveField("Phase", runtimev1alpha1.FenceEnforcerFailed), HaveField("Message", ContainSubstring("missed it")))))
		}).Should(Succeed())

		By("the withdrawal of epoch 1's attachment")
		_, err := byName.Backend.Withdraw(ctx, &networkruntimev1alpha1.WithdrawRequest{AttachmentId: ns.Name + "-1", Subject: subject, Epoch: 1})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
			g.Expect(fenceOf(g, "web.e2").Annotations).NotTo(HaveKey(runtimev1alpha1.AnnotationHostExclusionConfirmed))
		}).Should(Succeed())
	})

	It("is not ordered while the cell holds the recovery back, which the Machine says, but on the operator's word", func() {
		m := newMachine("small")
		heldBack("web.e1")
		waits := func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonHostsLost))
			g.Expect(c.Message).To(And(ContainSubstring("3 of the cell's 4 hosts"), ContainSubstring(computev1alpha1.AnnotationReschedule)))
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Labels).NotTo(HaveKey(runtimev1alpha1.LabelEndHostGeneration))
			g.Expect(k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.Fence{})).To(MatchError(apierrors.IsNotFound, "IsNotFound"))
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.LostHosts).To(HaveExactElements(lost(1)), "the host is lost, whether or not the cell asks for the recovery")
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
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(f.Spec.LostHosts).To(BeEmpty())
		}).Should(Succeed())
	})

	It("needs no word of the operator of its own where the network cannot cut it off, once the whole cell is vouched for", func() {
		m := newMachine("small") // whose class requires host fencing
		placeAtHome("web.e1")
		networkCutsOffNoHost()
		requestRecoveryOn("web.e1", host(1))
		Eventually(func(g Gomega) {
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonHostFencingUnavailable))
		}).Should(Succeed())
		noFence(Default, "web.e1")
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
