// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const w = int64(runtimev1alpha1.DelegatedEpochs)

var _ = Describe("a delegated Machine", func() {
	const poolEnforcer = runtimev1alpha1.VolumePoolEnforcerPrefix + "dpool"

	newVolume := func(name string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName("dpool"))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		return vol
	}

	// machineOf creates Machine web, of class, with volume root and interface
	// eth0; machine, of class delegated.
	machineOf := func(class string, change ...func(*computev1alpha1.Machine)) (*computev1alpha1.Machine, *storagev1alpha1.Volume) {
		vol := newVolume("web-root")
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
			Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "web-root"}}},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "dnet"}}},
		}}
		for _, c := range change {
			c(m)
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m, vol
	}
	machine := func() (*computev1alpha1.Machine, *storagev1alpha1.Volume) { return machineOf("delegated") }

	assignment := func(g Gomega, epoch int64) *runtimev1alpha1.MachineInstance {
		a := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d", epoch)), a)).To(Succeed())
		return a
	}
	inPhase := func(epoch int64, phase runtimev1alpha1.DelegationPhase) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		var a *runtimev1alpha1.MachineInstance
		Eventually(func(g Gomega) {
			a = assignment(g, epoch)
			g.Expect(instance.DelegationPhaseOf(a)).To(Equal(phase))
		}).Should(Succeed())
		return a
	}
	active := func(epoch int64) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		return inPhase(epoch, runtimev1alpha1.DelegationPhaseActive)
	}

	// movedTo checks that m runs its next delegation, at epoch next, and that nothing of epoch is left but its Fence.
	movedTo := func(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, epoch, next int64) {
		GinkgoHelper()
		a := active(next)
		Expect(a.Spec.Delegation.UpToEpoch).To(Equal(next + w))
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(Equal(next))
		Expect(got.Status.DelegatedUpToEpoch).To(Equal(next + w))
		Eventually(func(g Gomega) {
			for name, obj := range map[string]client.Object{
				fmt.Sprintf("web.e%d", epoch):      &runtimev1alpha1.MachineInstance{},
				fmt.Sprintf("web.e%d.root", epoch): &runtimev1alpha1.VolumeAttachment{},
				fmt.Sprintf("web.e%d.eth0", epoch): &runtimev1alpha1.NetworkAttachment{},
			} {
				g.Expect(k8sClient.Get(ctx, key(name), obj)).To(Satisfy(apierrors.IsNotFound), name)
			}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			// An epoch in between that only held a place never had the volume.
			g.Expect(vol.Status.AttachmentEpoch).To(Equal(epoch + w + 1 + w))
		}).Should(Succeed())
	}
	// movedOn is movedTo the epoch right after the range.
	movedOn := func(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, epoch int64) {
		GinkgoHelper()
		movedTo(m, vol, epoch, epoch+w+1)
	}

	gone := func(names ...string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web"), &computev1alpha1.Machine{})).To(Satisfy(apierrors.IsNotFound))
			g.Expect(k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
			for _, name := range append(names, "web.e1.root") {
				g.Expect(k8sClient.Get(ctx, key(name), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound), name)
			}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
		}).Should(Succeed())
	}

	hold := func(steps ...testenv.DelegateStep) {
		spec := ns.Name
		delegates.Hold(func(s testenv.DelegateStep, obj client.Object) bool {
			for _, step := range steps {
				if s == step && obj.GetNamespace() == spec {
					return true
				}
			}
			return false
		})
		DeferCleanup(delegates.Hold, (func(testenv.DelegateStep, client.Object) bool)(nil))
	}
	release := func() { delegates.Hold(nil) }

	gives := place // a place, to an instance that holds one
	place := func(cc *computev1alpha1.ComputeCell) {
		a := assignment(Default, 1)
		Expect(k8sClient.Apply(ctx, runtimeac.MachineInstance(a.Name, ns.Name).WithUID(a.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID))),
			client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
	}

	records := func() instance.Records {
		return instance.Records{Client: k8sClient, Reader: k8sClient, Owner: client.FieldOwner(lifecycle.FieldManager)}
	}
	// writes makes the write of a pass that then stopped.
	writes := func(change func(*runtimev1alpha1.InstanceDelegationStatus)) {
		GinkgoHelper()
		Eventually(func() error { return records().Update(ctx, assignment(Default, 1), change) }).Should(Succeed())
	}

	Describe("the operator's recover annotation", func() {
		It("fences the whole range by the record, then takes the epoch after it", func() {
			hold(testenv.StepFence(poolEnforcer))
			m, vol := machine()
			a := active(1)
			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
				g.Expect(f.Spec.DelegatedUpToEpoch).To(Equal(1 + w))
				g.Expect(f.Spec.AssignmentRef).To(Equal(&runtimev1alpha1.AssignmentReference{Name: "web.e1", UID: a.UID}))
				g.Expect(f.Spec.Network.UpToEpoch).To(Equal(1 + w))
				g.Expect(f.Spec.Network.Plugins).To(Equal([]runtimev1alpha1.FenceNetworkPlugin{{Plugin: "dnet", Interfaces: []string{"eth0"}}}))
				g.Expect(f.Spec.Volumes).To(Equal([]runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, Pool: "dpool", UpToEpoch: 1 + w}}))
				g.Expect(f.Spec.Enforcers).To(ConsistOf("dnet", poolEnforcer))
				g.Expect(f.Spec.HostAddresses).To(BeEmpty())
				g.Expect(f.Status.Enforcers).To(HaveLen(1), "the network's backend ended it, the volume's did not")
				g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonFencing))
			}).Should(Succeed())
			Consistently(func(g Gomega) {
				got := assignment(g, 1)
				g.Expect(got.Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseRevoking))
				g.Expect(got.Status.Delegation.RevokeReason).To(Equal(runtimev1alpha1.FenceReasonManual))
				g.Expect(instance.RecordOf(got)).To(HaveLen(2))
				g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			}).WithTimeout(time.Second).Should(Succeed(), "partly revoked is not revoked")

			release()
			movedOn(m, vol, 1)
			Expect(recoveryOf(Default, m).Reason).To(Equal(computev1alpha1.ReasonAdvancing))
			asBroker("web.e1002", runtimeac.MachineInstanceStatus().WithState(runtimev1alpha1.InstanceStateRunning))
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonRecovered)) }).Should(Succeed())
		})

		// onHost has the assignment's execution bound to host(1), which its cell lists as
		// lost or not. reports changes that.
		ref := func() runtimev1alpha1.HostReference {
			return runtimev1alpha1.HostReference{Name: host(1), UID: "uid-1", Generation: "x"}
		}
		reports := func(cc *computev1alpha1.ComputeCell, lost bool) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
				cc.Status.Hosts = []computev1alpha1.CellHost{{Name: ref().Name, UID: ref().UID, Generation: ref().Generation, Lost: lost, Addresses: []string{address(1)}}}
				g.Expect(k8sClient.Status().Update(ctx, cc)).To(Succeed())
			}).Should(Succeed())
		}
		onHost := func(lost bool) *computev1alpha1.ComputeCell {
			GinkgoHelper()
			active(1)
			cc := testenv.CreateCell(ctx, k8sClient, "hosts-"+ns.Name, nil, hostRange())
			place(cc)
			reports(cc, lost)
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(address(1)).WithExecution(runtimeac.InstanceExecution().WithEpoch(2).
				WithHostRef(runtimeac.HostReference().WithName(ref().Name).WithUID(ref().UID).WithGeneration(ref().Generation))))
			return cc
		}
		It("asks its cell for nothing, and requires the exclusion of its lost host", func() {
			m, vol := machine()
			onHost(true) // a cell that never connected
			Consistently(func(g Gomega) { noFence(g, "web.e1") }).WithTimeout(time.Second).Should(Succeed(), "its cell recovers it by itself")
			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
				g.Expect(f.Spec.HostAddresses).To(ConsistOf(address(1)))
				g.Expect(f.Spec.CellLost).To(BeFalse())
			}).Should(Succeed())
			movedOn(m, vol, 1)
		})

		// Security review, finding 2.
		It("asks its cell for nothing either if that names a host that is not in its list", func() {
			m, vol := machine()
			cc := onHost(false)
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
				cc.Status.Hosts = nil
				g.Expect(k8sClient.Status().Update(ctx, cc)).To(Succeed())
			}).Should(Succeed())
			annotate(m, "1")
			Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.HostExclusionRequired).To(BeTrue()) }).Should(Succeed())
			movedOn(m, vol, 1)
		})

		It("requires nothing of a host that works for others", func() {
			m, vol := machine()
			onHost(false)
			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.HostAddresses).To(BeEmpty())
				g.Expect(f.Spec.HostExclusionRequired).To(BeFalse())
			}).Should(Succeed())
			movedOn(m, vol, 1)
		})

		It("has the open Fence require the exclusion of its host once that is lost", func() {
			hold(testenv.StepFence("dnet"), testenv.StepFence(poolEnforcer))
			m, vol := machine()
			cc := onHost(false)
			annotate(m, "1")
			Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.HostExclusionRequired).To(BeFalse()) }).Should(Succeed())
			reports(cc, true)
			Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.HostExclusionRequired).To(BeTrue()) }).Should(Succeed())
			release()
			movedOn(m, vol, 1)
		})

		It("waits for the operator's word on the cell if that is Lost", func() {
			m, vol := machine()
			cc := onHost(true)
			loss := "loss-" + ns.Name
			testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
			annotate(m, "1")
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion)) }).Should(Succeed())
			noFence(Default, "web.e1")
			testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
			Eventually(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").Spec.CellLost).To(BeTrue()) }).Should(Succeed())
			movedOn(m, vol, 1)
		})

		It("is accepted while a backend has not accepted the delegation yet", func() {
			hold(testenv.StepDelegate)
			m, vol := machine()
			Eventually(func(g Gomega) { g.Expect(instance.RecordOf(assignment(g, 1))).To(HaveLen(2)) }).Should(Succeed())
			annotate(m, "1")
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(1 + w + 1)) }).Should(Succeed())
			release()
			movedOn(m, vol, 1)
		})
	})

	Describe("a Lost cell", func() {
		It("holds it until the exclusion is confirmed, then fences every host address of the cell", func() {
			m, vol := machine()
			active(1)
			cc := testenv.CreateCell(ctx, k8sClient, "dcell-"+ns.Name, nil, hostRange())
			healthy := testenv.CreateCell(ctx, k8sClient, "healthy-"+ns.Name, nil, otherRange())
			hosts := func(cell *computev1alpha1.ComputeCell, addresses ...string) {
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cell), cell)).To(Succeed())
					cell.Status.Hosts = nil
					for i, a := range addresses {
						cell.Status.Hosts = append(cell.Status.Hosts, computev1alpha1.CellHost{Name: host(i + 1), UID: cell.UID, Generation: "x", Addresses: []string{a}})
					}
					g.Expect(k8sClient.Status().Update(ctx, cell)).To(Succeed())
				}).Should(Succeed())
			}
			hosts(cc, address(1), address(2), address(9), otherAddress(1))
			hosts(healthy, address(9))
			place(cc)
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(address(1), address(3), otherAddress(2)).WithState(runtimev1alpha1.InstanceStateRunning))
			loss := "loss-" + ns.Name
			testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
			Eventually(func(g Gomega) {
				c := recoveryOf(g, m)
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion))
				g.Expect(c.Message).To(ContainSubstring(loss))
			}).Should(Succeed())
			Consistently(func(g Gomega) {
				noFence(g, "web.e1")
				g.Expect(assignment(g, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive), "nothing is decided yet")
			}).WithTimeout(time.Second).Should(Succeed())

			testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonCellLost))
				g.Expect(f.Spec.HostAddresses).To(ConsistOf(address(1), address(2), address(3), address(9)),
					"all of the cell's own, also the one a healthy cell claims, and none of that cell's")
				g.Expect(f.Spec.CellLost).To(BeTrue(), "every host of the cell is lost, also one that central never heard of")
				g.Expect(f.Spec.HostExclusionRequired).To(BeFalse(), "the operator confirmed the cell's exclusion")
			}).Should(Succeed())
			movedOn(m, vol, 1)
		})

		It("holds the operator's order, and a Fence decided before the loss, until the exclusion is confirmed", func() {
			m, vol := machine()
			active(1)
			cc := testenv.CreateCell(ctx, k8sClient, "hold-"+ns.Name, nil)
			place(cc)
			loss := "loss-" + ns.Name
			testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
			annotate(m, "1")
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion)) }).Should(Succeed())
			Expect(assignment(Default, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
			// Revoking was written before the cell was lost, the Fence was not.
			writes(func(d *runtimev1alpha1.InstanceDelegationStatus) {
				d.Phase, d.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonManual
			})
			Consistently(func(g Gomega) { noFence(g, "web.e1") }).WithTimeout(time.Second).Should(Succeed())
			testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
			movedOn(m, vol, 1)
			Expect(fenceOf(Default, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
		})

		It("is resumed from Revoking alone when the cell came back before the Fence was made", func() {
			m, vol := machine()
			active(1)
			cc := testenv.CreateCell(ctx, k8sClient, "back-"+ns.Name, nil)
			place(cc)
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(address(1)))
			writes(func(d *runtimev1alpha1.InstanceDelegationStatus) {
				d.Phase, d.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonCellLost
			})
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonCellLost))
				g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "its hosts are alive")
			}).Should(Succeed())
			movedOn(m, vol, 1)
		})
	})

	It("is resumed after Revoked, and waits there while it cannot be delegated again", func() {
		m, vol := machine()
		active(1)
		delegates.Says(ctx, "dnet", false, true)
		DeferCleanup(func() { delegates.Says(ctx, "dnet", true, true) })
		annotate(m, "1")
		inPhase(1, runtimev1alpha1.DelegationPhaseRevoked)
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionDelegationReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonProviderDoesNotSupportDelegation))
			g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonProviderDoesNotSupportDelegation))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(time.Second).Should(Succeed(), "no fall-back to an undelegated epoch")
		delegates.Says(ctx, "dnet", true, true)
		movedOn(m, vol, 1)
	})

	It("goes by a Fence made by hand that ends above its record, and by no other", func() {
		m, vol := machine()
		a := active(1)
		byHand := func(assignment runtimev1alpha1.AssignmentReference) *runtimev1alpha1.Fence {
			return &runtimev1alpha1.Fence{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1", Labels: map[string]string{
					runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: string(m.UID), runtimev1alpha1.LabelEpoch: "1"}},
				Spec: runtimev1alpha1.FenceSpec{
					MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: m.UID}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonManual,
					DelegatedUpToEpoch: 1 + w, BurnedUpToEpoch: 5000, AssignmentRef: &assignment,
					Network: &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: 5000, Interfaces: []string{"eth0"},
						Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "dnet", Interfaces: []string{"eth0"}}}},
					Volumes:   []runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, Pool: "dpool", UpToEpoch: 7000}},
					Enforcers: []string{"dnet", poolEnforcer},
				},
			}
		}
		other := byHand(runtimev1alpha1.AssignmentReference{Name: "web.e1", UID: "another"})
		Expect(k8sClient.Create(ctx, other)).To(Succeed())
		inPhase(1, runtimev1alpha1.DelegationPhaseRevoking)
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
			g.Expect(c.Message).To(ContainSubstring("it is not of assignment " + string(a.UID)))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(time.Second).Should(Succeed())

		// The controller makes its own once the name is free: either ends it.
		Expect(k8sClient.Delete(ctx, other)).To(Succeed())
		Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, byHand(runtimev1alpha1.AssignmentReference{Name: "web.e1", UID: a.UID})))).To(Succeed())
		movedOn(m, vol, 1)
	})

	It("refuses the late writes of a deposed controller", func() {
		hold(testenv.StepFence(poolEnforcer))
		m, _ := machine()
		read := active(1)
		annotate(m, "1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())
		frozen := assignment(Default, 1)

		late := func(change func(*runtimev1alpha1.InstanceDelegationStatus)) error {
			return records().Update(ctx, read.DeepCopy(), change)
		}
		Expect(late(func(d *runtimev1alpha1.InstanceDelegationStatus) {
			d.Phase, d.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonCellLost
		})).To(Satisfy(apierrors.IsConflict), "another end of it")
		Expect(late(func(d *runtimev1alpha1.InstanceDelegationStatus) { d.Subjects = nil })).To(Satisfy(apierrors.IsConflict), "a shorter record")
		Expect(late(func(d *runtimev1alpha1.InstanceDelegationStatus) {
			d.Subjects.Volumes = append(d.Subjects.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: "late", Pool: "dpool", UpToEpoch: 1 + w})
		})).To(Satisfy(apierrors.IsConflict), "an addition")
		Expect(k8sClient.Create(ctx, lifecycle.DelegationFenceFor(m, frozen, lifecycle.HostCut{}))).To(Satisfy(apierrors.IsAlreadyExists), "a second Fence")
		Expect(instance.RecordOf(assignment(Default, 1))).To(Equal(instance.RecordOf(frozen)))
	})

	Describe("with the reschedule annotation", func() {
		// onHost reports the execution of epoch on host n, which its connected cell cc lists.
		onHost := func(cc *computev1alpha1.ComputeCell, epoch int64, n int, lost bool, conditions ...*metav1ac.ConditionApplyConfiguration) {
			GinkgoHelper()
			ref := runtimev1alpha1.HostReference{Name: host(n), UID: types.UID("uid-" + host(n)), Generation: "x"}
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
				cc.Status.Hosts = []computev1alpha1.CellHost{{Name: ref.Name, UID: ref.UID, Generation: ref.Generation, Lost: lost, Addresses: []string{address(n)}}}
				g.Expect(k8sClient.Status().Update(ctx, cc)).To(Succeed())
			}).Should(Succeed())
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(ref.Name).WithHostAddresses(address(n)).WithState(runtimev1alpha1.InstanceStateRunning).
				WithExecution(runtimeac.InstanceExecution().WithEpoch(epoch).
					WithHostRef(runtimeac.HostReference().WithName(ref.Name).WithUID(ref.UID).WithGeneration(ref.Generation))).
				WithConditions(conditions...))
		}
		recorded := func(g Gomega, m *computev1alpha1.Machine) *computev1alpha1.MachineReschedule {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			return got.Status.Reschedule
		}
		start := func() (*computev1alpha1.Machine, *storagev1alpha1.Volume, *computev1alpha1.ComputeCell) {
			GinkgoHelper()
			m, vol := machine()
			active(1)
			cc, _ := connectedCell("hosts-"+ns.Name, hostRange())
			place(cc)
			return m, vol, cc
		}

		It("shows what its VM may have lost in its cell, also if nothing was waited for", func() {
			m, _, cc := start()
			says := func(reason, message string) *metav1ac.ConditionApplyConfiguration {
				return metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionTrue).
					WithReason(reason).WithMessage(message).WithLastTransitionTime(metav1.Now())
			}
			shows := func(what string) {
				GinkgoHelper()
				Eventually(func(g Gomega) {
					c := recoveryOf(g, m)
					g.Expect(c).NotTo(BeNil())
					g.Expect(*c).To(And(HaveField("Status", metav1.ConditionTrue), HaveField("Reason", computev1alpha1.ReasonRecovered),
						HaveField("Message", "in cell "+cc.Name+": "+what)))
				}).Should(Succeed())
			}
			onHost(cc, 3, 2, false, says(runtimev1alpha1.ReasonReleaseUnsure, "host 1 was not sure"))
			shows("host 1 was not sure")
			onHost(cc, 4, 1, false, says(runtimev1alpha1.ReasonMemoryDropped, "host 2 did not confirm"))
			shows("host 2 did not confirm")
			noFence(Default, "web.e1")
		})

		DescribeTable("moves as planned while its host works", func(says ...*metav1ac.ConditionApplyConfiguration) {
			m, _, cc := start()
			onHost(cc, 2, 1, false, says...)
			reschedule(m, "a")
			Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 2}))
			expectMigration(m, string(computev1alpha1.MigrationPhasePreparing), "")
			Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1002"), &runtimev1alpha1.MachineInstance{}).Should(Succeed(), "the next place is held first")
			noFence(Default, "web.e1")
		},
			Entry("and its cell says nothing"),
			Entry("and its cell has no room for it, as most of its hosts are lost", metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).
				WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonNoPlaceInCell).WithMessage("3 of the cell's 4 hosts are lost").
				WithLastTransitionTime(metav1.Now())))

		It("takes the Machine from its cell and cuts it off if the cell holds the recovery back, and it gets a new range", func() {
			m, vol, cc := start()
			held := metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionFalse).
				WithReason(runtimev1alpha1.ReasonHostsLost).WithMessage("3 of the cell's 4 hosts are lost").WithLastTransitionTime(metav1.Now())
			onHost(cc, 2, 1, true, held)
			waits := func(g Gomega) {
				g.Expect(recoveryOf(g, m)).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
				noFence(g, "web.e1")
				g.Expect(assignment(g, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
			}
			Eventually(waits).Should(Succeed())
			Consistently(waits).WithTimeout(time.Second).Should(Succeed())

			reschedule(m, "a")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
				g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			}).Should(Succeed())
			Expect(recorded(Default, m)).To(HaveValue(And(HaveField("Value", "a"), HaveField("Epoch", int64(2)))))
			movedOn(m, vol, 1)
		})

		It("does not show the Machine recovered while its cell waits for the lost host to be cut off, but what for", func() {
			m, _, cc := start()
			says := func(reason, message string) *metav1ac.ConditionApplyConfiguration {
				return metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionFalse).
					WithReason(reason).WithMessage(message).WithLastTransitionTime(metav1.Now())
			}
			onHost(cc, 2, 1, true, says(runtimev1alpha1.ReasonHostsLost, "3 of the cell's 4 hosts are lost"))
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonHostsLost)) }).Should(Succeed())

			onHost(cc, 2, 1, true, says(runtimev1alpha1.ReasonWaitingForFence, "annotate that Fence"))
			waits := func(g Gomega) {
				g.Expect(recoveryOf(g, m)).To(HaveValue(And(HaveField("Status", metav1.ConditionFalse), HaveField("Reason", computev1alpha1.ReasonFencing),
					HaveField("Message", "in cell "+cc.Name+": annotate that Fence"))))
				noFence(g, "web.e1")
			}
			Eventually(waits).Should(Succeed())
			Consistently(waits).WithTimeout(time.Second).Should(Succeed())

			onHost(cc, 3, 2, false)
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonRecovered)) }).Should(Succeed())
		})

		It("is no word that a host is off which the network cannot cut off: the Machine shows that its cell waits, until the operator recovers it", func() {
			m, _, cc := start()
			back := metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionFalse).
				WithReason(runtimev1alpha1.ReasonHostFencingUnavailable).WithMessage("epoch 1 waits for its lost host to come back").WithLastTransitionTime(metav1.Now())
			onHost(cc, 2, 1, true, back)
			waits := func(g Gomega) {
				g.Expect(recoveryOf(g, m)).To(HaveValue(And(HaveField("Reason", computev1alpha1.ReasonHostFencingUnavailable),
					HaveField("Message", "epoch 1 waits for its lost host to come back"))))
				noFence(g, "web.e1")
				g.Expect(assignment(g, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
				_, st := migrationOf(g, m)
				g.Expect(st).To(BeNil())
			}
			Eventually(waits).Should(Succeed())
			reschedule(m, "a")
			Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 2}))
			Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
				g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			}).Should(Succeed())
		})
	})

	DescribeTable("has an operator's order wait for the word that its host is off, as the network cannot cut it off and central knows of no loss", func(says ...*metav1ac.ConditionApplyConfiguration) {
		// dnet has no way to cut off a host.
		fenced := "fenced-" + ns.Name
		testenv.CreateNetworkClass(ctx, k8sClient, fenced, "dnet", networkingv1alpha1.HostFencingRequired)
		m, _ := machineOf("delegated", func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.ClassName = fenced })
		active(1)
		hold(testenv.StepFence("dnet")) // it would enforce any Fence
		cc, _ := connectedCell("hosts-"+ns.Name, hostRange())
		place(cc)
		ref := runtimev1alpha1.HostReference{Name: host(1), UID: "uid-1", Generation: "x"}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
			cc.Status.Hosts = []computev1alpha1.CellHost{{Name: ref.Name, UID: ref.UID, Generation: ref.Generation}}
			g.Expect(k8sClient.Status().Update(ctx, cc)).To(Succeed())
		}).Should(Succeed())
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(ref.Name).WithState(runtimev1alpha1.InstanceStateRunning).WithConditions(says...).
			WithExecution(runtimeac.InstanceExecution().WithEpoch(2).WithHostRef(runtimeac.HostReference().WithName(ref.Name).WithUID(ref.UID).WithGeneration(ref.Generation))))
		annotate(m, "1")
		waits := func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			g.Expect(assignment(g, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseRevoking))
			// The text names who has not enforced the Fence yet. Once that is dnet alone, it stays.
			missing, _ := lifecycle.Unenforced(f)
			g.Expect(missing).To(ConsistOf("dnet"))
			g.Expect(lifecycle.Fencing(f, host(1)).Message).To(Equal(recoveryOf(g, m).Message))
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())
	},
		Entry("nobody does yet"),
		Entry("its cell does, and its list of hosts is older", metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionFalse).
			WithReason(runtimev1alpha1.ReasonHostFencingUnavailable).WithMessage("epoch 1 waits for its lost host to come back").WithLastTransitionTime(metav1.Now())))

	Describe("a planned move", func() {
		// Beside the assignment an instance above its range holds the next place, and
		// the next range starts above that.
		const held, next = 1 + w + 1, 1 + w + 2
		holds := func() *runtimev1alpha1.MachineInstance {
			GinkgoHelper()
			h := &runtimev1alpha1.MachineInstance{}
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key("web.e1002"), h)).To(Succeed())
				g.Expect(h.Spec.Reservation).NotTo(BeNil())
			}).Should(Succeed())
			Expect(h.Spec.Role).To(Equal(runtimev1alpha1.RoleReservation))
			return h
		}
		placeIsGone := func() {
			GinkgoHelper()
			Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1002"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		}
		// nothingIsGranted: the instance that holds the place never gets a grant.
		nothingIsGranted := func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1002.root"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
			g.Expect(k8sClient.Get(ctx, key("web.e1002.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
		}
		// asks has the cell of the assignment say that it has no place for the Machine.
		asks := func(asks bool) {
			GinkgoHelper()
			status := runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateRunning)
			if asks {
				status.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionMigrationRequested).WithStatus(metav1.ConditionTrue).
					WithReason(runtimev1alpha1.ReasonNoPlaceInCell).WithMessage("0/2 hosts fit").WithLastTransitionTime(metav1.Now()))
			}
			asBroker("web.e1", status)
		}

		It("holds the next place first, stops it, then releases it, and goes on at the next range there", func() {
			m, vol := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "from-"+ns.Name, nil))
			to, _ := connectedCell("to-" + ns.Name)
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateRunning))
			annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: to.Name})
			Expect(holds().Spec.PreviousCellRef).To(Equal(&runtimev1alpha1.CellObjectReference{Name: to.Name, UID: to.UID}))
			expectMigration(m, string(computev1alpha1.MigrationPhasePreparing), "live refused")
			Consistently(func(g Gomega) {
				g.Expect(assignment(g, 1).Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff), "it runs until there is a place")
				nothingIsGranted(g)
			}).WithTimeout(time.Second).Should(Succeed())
			gives("web.e1002")
			Eventually(func(g Gomega) { g.Expect(assignment(g, 1).Spec.Power).To(Equal(runtimev1alpha1.PowerOff)) }).Should(Succeed())
			noFence(Default, "web.e1")
			Expect(assignment(Default, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive), "it may still be given up")
			st := expectMigration(m, string(computev1alpha1.MigrationPhaseStopping), "live refused")
			Expect(st.TargetEpoch).To(Equal(held))

			holdGrant("web.e1.eth0")
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateStopped).WithConditions(readyNow("web.e1")))
			Expect(inPhase(1, runtimev1alpha1.DelegationPhaseRevoking).Status.Delegation.RevokeReason).To(BeEmpty(), "its cell and the backends let go of it")
			expectMigration(m, string(computev1alpha1.MigrationPhaseStopping), "waiting for")
			Consistently(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).WithTimeout(time.Second).Should(Succeed())
			Consistently(func(g Gomega) { nothingIsGranted(g) }).WithTimeout(time.Second).Should(Succeed(), "the volume has one holder")
			letGrantGo("web.e1.eth0")
			movedTo(m, vol, 1, next)
			noFence(Default, "web.e1")
			a := assignment(Default, next)
			Expect(a.Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff))
			nothingIsGranted(Default)

			Consistently(func(g Gomega) {
				h := &runtimev1alpha1.MachineInstance{}
				g.Expect(k8sClient.Get(ctx, key("web.e1002"), h)).To(Succeed())
				g.Expect(h.DeletionTimestamp).To(BeNil())
			}).WithTimeout(time.Second).Should(Succeed(), "the place is held until the first run of the new range has it")
			expectMigration(m, string(computev1alpha1.MigrationPhaseSwitchingOver), "")
			runs := runtimeac.MachineInstanceStatus().WithExecution(runtimeac.InstanceExecution().WithEpoch(next + 1).
				WithHostRef(runtimeac.HostReference().WithName(host(2)).WithUID("uid-2").WithGeneration("x")))
			asBroker(a.Name, runs.WithHost(host(2)).WithState(runtimev1alpha1.InstanceStatePending))
			placeIsGone()
			asBroker(a.Name, runs.WithState(runtimev1alpha1.InstanceStateRunning))
			expectMigration(m, computev1alpha1.ReasonSucceeded, "")
		})

		It("says after a move what its old host was not sure of, which its cell cut off", func() {
			m, vol := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "from-"+ns.Name, nil))
			to, _ := connectedCell("to-" + ns.Name)
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateRunning))
			annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: to.Name})
			holds()
			gives("web.e1002")
			toldToStop("web.e1")
			holdGrant("web.e1.eth0")
			says := lifecycle.CutOffMessage(host(1))
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateStopped).WithConditions(readyNow("web.e1"),
				metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionTrue).
					WithReason(runtimev1alpha1.ReasonReleaseUnsure).WithMessage(says).WithLastTransitionTime(metav1.Now())))
			inPhase(1, runtimev1alpha1.DelegationPhaseRevoking)
			letGrantGo("web.e1.eth0")
			movedTo(m, vol, 1, next)
			noFence(Default, "web.e1")
			expectMigration(m, string(computev1alpha1.MigrationPhaseSwitchingOver), says)
			runs := runtimeac.MachineInstanceStatus().WithHost(host(2)).WithState(runtimev1alpha1.InstanceStateRunning).WithExecution(runtimeac.InstanceExecution().WithEpoch(next + 1).
				WithHostRef(runtimeac.HostReference().WithName(host(2)).WithUID("uid-2").WithGeneration("x")))
			asBroker(assignment(Default, next).Name, runs)
			expectMigration(m, computev1alpha1.ReasonSucceeded, says)
		})

		It("goes to another cell when its own has no place for it", func() {
			m, vol := machine()
			active(1)
			from := testenv.CreateCell(ctx, k8sClient, "full-"+ns.Name, nil)
			place(from)
			asks(true)
			h := holds()
			Expect(h.Spec.PreviousCellRef).To(BeNil(), "no cell is preferred, least of all its own")
			Expect(expectMigration(m, string(computev1alpha1.MigrationPhasePreparing), "live refused").Trigger).To(Equal(computev1alpha1.MigrationTriggerDrain))
			gives("web.e1002")
			toldToStop("web.e1")
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateStopped).WithConditions(readyNow("web.e1"),
				metav1ac.Condition().WithType(runtimev1alpha1.ConditionMigrationRequested).WithStatus(metav1.ConditionTrue).
					WithReason(runtimev1alpha1.ReasonNoPlaceInCell).WithMessage("0/2 hosts fit").WithLastTransitionTime(metav1.Now())))
			movedTo(m, vol, 1, next)
			noFence(Default, "web.e1")
		})

		It("runs on where it is if no cell has a place for it, and says so", func() {
			m, _ := machine()
			active(1)
			from := testenv.CreateCell(ctx, k8sClient, "full-"+ns.Name, nil)
			place(from)
			asks(true)
			noRoom(m, held, "other")
			expectMigration(m, computev1alpha1.ReasonRolledBack, "no host has room")
			placeIsGone()
			Expect(assignment(Default, 1).Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff))
			Expect(epochOf(Default, m)).To(Equal(int64(1)))
			active(1)
		})

		It("stays once its cell has a place for it after all", func() {
			m, _ := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "full-"+ns.Name, nil))
			asks(true)
			holds()
			asks(false)
			expectMigration(m, computev1alpha1.ReasonRolledBack, "nothing asks for the migration any more")
			placeIsGone()
			active(1)
		})

		It("is powered on again if the cell with its next place goes away before the release", func() {
			m, _ := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "from-"+ns.Name, nil))
			to, away := connectedCell("to-" + ns.Name)
			annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: to.Name})
			h := holds()
			Expect(k8sClient.Apply(ctx, runtimeac.MachineInstance(h.Name, ns.Name).WithUID(h.UID).
				WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(to.Name).WithUID(to.UID))),
				client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
			gives("web.e1002")
			toldToStop("web.e1")
			away()
			expectMigration(m, computev1alpha1.ReasonRolledBack, "is disconnected")
			Eventually(func(g Gomega) { g.Expect(assignment(g, 1).Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff)) }).Should(Succeed())
			placeIsGone()
			active(1)
		})

		// A guest that its host could not power on again is Stopped as well. It may
		// run at any moment, until the host saw that it is to be off.
		It("does not take a Stopped from before for the stop it asked for", func() {
			m, vol := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "from-"+ns.Name, nil))
			to, _ := connectedCell("to-" + ns.Name)
			before := readyNow("web.e1")
			stopped := func(ready *metav1ac.ConditionApplyConfiguration) {
				GinkgoHelper()
				asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateStopped).WithConditions(ready))
			}
			stopped(before)
			annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: to.Name})
			gives("web.e1002")
			toldToStop("web.e1")
			stopped(before)
			Consistently(func(g Gomega) {
				a := assignment(g, 1)
				g.Expect(a.Status.State).To(Equal(runtimev1alpha1.InstanceStateStopped))
				g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive), "nothing is released")
				g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			}).WithTimeout(3 * time.Second).Should(Succeed())
			expectMigration(m, string(computev1alpha1.MigrationPhaseStopping), "")

			stopped(readyNow("web.e1"))
			movedTo(m, vol, 1, next)
			noFence(Default, "web.e1")
		})

		It("is given up before the stop is over, and burns only its target epoch", func() {
			m, _ := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "stay-"+ns.Name, nil))
			annotateMigrate(m, "1", nil)
			gives("web.e1002")
			expectMigration(m, string(computev1alpha1.MigrationPhaseStopping), "")
			annotateMigrate(m, "", nil)
			expectMigration(m, computev1alpha1.ReasonRolledBack, "")
			placeIsGone()
			Eventually(func(g Gomega) { g.Expect(assignment(g, 1).Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff)) }).Should(Succeed())
			noFence(Default, "web.e1")
			active(1)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			Expect(lifecycle.NextEpoch(m)).To(Equal(next))
		})
	})

	Describe("that its cell gives back for want of room", func() {
		gaveBack := func(name string, run int64) {
			GinkgoHelper()
			asBroker(name, runtimeac.MachineInstanceStatus().WithExecution(runtimeac.InstanceExecution().WithEpoch(run).
				WithRelease(runtimeac.ExecutionRelease().WithReason(runtimev1alpha1.ExecutionNoRoom).WithSince(metav1.Now().Rfc3339Copy()))))
		}
		placeAt := func(epoch int64, cc *computev1alpha1.ComputeCell) {
			GinkgoHelper()
			a := active(epoch)
			Expect(k8sClient.Apply(ctx, runtimeac.MachineInstance(a.Name, ns.Name).WithUID(a.UID).
				WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID))),
				client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		}

		It("gets a new range, without a Fence, and the cell that gave it back last is the last choice", func() {
			m, _ := machine()
			a, b := testenv.CreateCell(ctx, k8sClient, "a-"+ns.Name, nil), testenv.CreateCell(ctx, k8sClient, "b-"+ns.Name, nil)
			epoch := int64(1)
			for _, round := range []struct {
				cell  *computev1alpha1.ComputeCell
				avoid []string
			}{{a, []string{a.Name}}, {b, []string{a.Name, b.Name}}, {a, []string{a.Name}}} { // the third time, a new round begins
				placeAt(epoch, round.cell)
				gaveBack(fmt.Sprintf("web.e%d", epoch), epoch+1)
				next := active(epoch + w + 1)
				Expect(next.Spec.AvoidCells).To(Equal(round.avoid))
				noFence(Default, fmt.Sprintf("web.e%d", epoch))
				epoch += w + 1
			}
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(epoch)) }).Should(Succeed())

			By("no cell taking it for the second time: central backs off before the next round, and only there")
			back := func(cc *computev1alpha1.ComputeCell) {
				GinkgoHelper()
				placeAt(epoch, cc)
				gaveBack(fmt.Sprintf("web.e%d", epoch), epoch+1)
			}
			last := func() *computev1alpha1.MachineRecoveryRecord {
				GinkgoHelper()
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
				Expect(m.Status.LastRecovery).NotTo(BeNil())
				return m.Status.LastRecovery.DeepCopy()
			}
			round := last()
			back(b)
			epoch += w + 1
			Expect(active(epoch).Spec.AvoidCells).To(Equal([]string{a.Name, b.Name}))
			Expect(last()).To(Equal(round), "a cell that was not asked since is asked at once")
			back(a)
			Eventually(func(g Gomega) {
				c := recoveryOf(g, m)
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBackingOff))
				g.Expect(c.Message).To(ContainSubstring(string(runtimev1alpha1.ExecutionNoRoom)))
				g.Expect(epochOf(g, m)).To(Equal(epoch))
			}).Should(Succeed())
			epoch += w + 1
			Expect(active(epoch).Spec.AvoidCells).To(Equal([]string{a.Name}))
			Expect(last().AdvancedAt.Sub(round.AdvancedAt.Time)).To(BeNumerically(">=", advanceBackoff))
		})

		It("goes to the place that a planned move holds for it, and nothing is stopped before", func() {
			m, vol := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "from-"+ns.Name, nil))
			to, _ := connectedCell("to-" + ns.Name)
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateRunning))
			annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: to.Name})
			gives("web.e1002")
			toldToStop("web.e1")
			gaveBack("web.e1", 3)
			movedTo(m, vol, 1, 1+w+2)
			noFence(Default, "web.e1")
		})

		It("does not stay where a move took it if that cell gives it back", func() {
			m, _ := machine()
			active(1)
			place(testenv.CreateCell(ctx, k8sClient, "from-"+ns.Name, nil))
			to, _ := connectedCell("to-" + ns.Name)
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateRunning))
			annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: to.Name})
			gives("web.e1002")
			toldToStop("web.e1")
			asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithState(runtimev1alpha1.InstanceStateStopped).WithConditions(readyNow("web.e1")))
			const next = 1 + w + 2
			placeAt(next, to)
			gaveBack(fmt.Sprintf("web.e%d", next), next+1)
			expectMigration(m, computev1alpha1.ReasonSucceeded, string(runtimev1alpha1.ExecutionNoRoom))
			Expect(active(next + w + 1).Spec.AvoidCells).To(Equal([]string{to.Name}))
			noFence(Default, fmt.Sprintf("web.e%d", next))
		})
	})

	Describe("its deletion", func() {
		It("releases every base grant, without a Fence, and is gone only then", func() {
			hold(testenv.StepRelease)
			m, vol := machine()
			active(1)
			for _, g := range []client.Object{&runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}} {
				name := "web.e1.root"
				if _, ok := g.(*runtimev1alpha1.NetworkAttachment); ok {
					name = "web.e1.eth0"
				}
				Expect(k8sClient.Get(ctx, key(name), g)).To(Succeed())
				holdAsBroker(g)
			}
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			a := inPhase(1, runtimev1alpha1.DelegationPhaseRevoking)
			Expect(a.Status.Delegation.RevokeReason).To(BeEmpty())
			Expect(a.DeletionTimestamp).NotTo(BeNil(), "its deletion is what stops the machine")
			Consistently(func(g Gomega) {
				noFence(g, "web.e1")
				g.Expect(instance.RecordOf(assignment(g, 1))).To(HaveLen(2))
				g.Expect(k8sClient.Get(ctx, key("web"), &computev1alpha1.Machine{})).To(Succeed())
			}).WithTimeout(time.Second).Should(Succeed())

			By("the cell letting go of both, and one backend releasing its own")
			for name, g := range map[string]client.Object{"web.e1.root": &runtimev1alpha1.VolumeAttachment{}, "web.e1.eth0": &runtimev1alpha1.NetworkAttachment{}} {
				Eventually(func(g2 Gomega) {
					g2.Expect(k8sClient.Get(ctx, key(name), g)).To(Succeed())
					g2.Expect(g.GetDeletionTimestamp()).NotTo(BeNil())
					controllerutil.RemoveFinalizer(g, runtimev1alpha1.FinalizerBroker)
					g2.Expect(k8sClient.Update(ctx, g, client.FieldOwner(broker.FieldManager))).To(Succeed())
				}).Should(Succeed())
			}
			spec := ns.Name
			delegates.Hold(func(s testenv.DelegateStep, obj client.Object) bool {
				_, isVolume := obj.(*runtimev1alpha1.VolumeAttachment)
				return s == testenv.StepRelease && obj.GetNamespace() == spec && isVolume
			})
			Eventually(func(g Gomega) {
				g.Expect(instance.RecordOf(assignment(g, 1))).To(Equal([]instance.Subject{{VolumeUID: vol.UID, Pool: "dpool", UpToEpoch: 1 + w}}))
			}).Should(Succeed())
			Expect(assignment(Default, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseRevoking), "partly released is not revoked")
			release()
			gone()
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed(), "the volume is kept")
		})

		It("says what its cell waits for if the guest does not stop, and is cut off on the operator's order", func() {
			hold(testenv.StepRelease)
			m, _ := machine()
			active(1)
			const word = "epoch 2 ends, and waits for its guest on host h1 to stop"
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			inPhase(1, runtimev1alpha1.DelegationPhaseRevoking)
			Eventually(func(g Gomega) {
				a := assignment(g, 1)
				meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLocalRecovery,
					Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonStopping, Message: word})
				g.Expect(k8sClient.Status().Update(ctx, a, client.FieldOwner(broker.FieldManager))).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				c := recoveryOf(g, m)
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReleasing))
				g.Expect(c.Message).To(And(ContainSubstring("to let go of"), HaveSuffix(": "+word)))
			}).Should(Succeed())
			noFence(Default, "web.e1")

			annotate(m, "1")
			gone()
		})

		It("releases a recorded subject whose grant was never created", func() {
			m, _ := machine()
			data := newVolume("data")
			active(1)
			hold(testenv.StepRelease)
			// A pass that recorded data stopped before its grant, and then the
			// record was frozen: the entry is all there is of it.
			writes(func(d *runtimev1alpha1.InstanceDelegationStatus) {
				d.Phase = runtimev1alpha1.DelegationPhaseRevoking
				d.Subjects.Volumes = append(d.Subjects.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: data.UID, Pool: "dpool", UpToEpoch: 1 + w})
			})
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			name := "web.e1." + string(data.UID)
			va := &runtimev1alpha1.VolumeAttachment{}
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key(name), va)).To(Succeed())
				g.Expect(va.DeletionTimestamp).NotTo(BeNil())
				g.Expect(va.Finalizers).To(ConsistOf(storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation))
			}).Should(Succeed())
			release()
			gone(name)
		})

		It("releases what is on record without a grant once the assignment is being deleted", func() {
			m, vol := machine()
			active(1)
			hold(testenv.StepRelease)
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			Expect(inPhase(1, runtimev1alpha1.DelegationPhaseRevoking).DeletionTimestamp).NotTo(BeNil())
			// The grants go without a release, so their entries are all there is of them.
			lost := map[string]client.Object{"web.e1.root": &runtimev1alpha1.VolumeAttachment{}, "web.e1.eth0": &runtimev1alpha1.NetworkAttachment{}}
			for name, g := range lost {
				Eventually(func(g2 Gomega) {
					g2.Expect(k8sClient.Get(ctx, key(name), g)).To(Succeed())
					g2.Expect(g.GetDeletionTimestamp()).NotTo(BeNil())
					g.SetFinalizers(nil)
					g2.Expect(k8sClient.Update(ctx, g)).To(Succeed())
				}).Should(Succeed())
			}

			again := map[string]client.Object{"web.e1." + string(vol.UID): &runtimev1alpha1.VolumeAttachment{}, "web.e1.eth0": &runtimev1alpha1.NetworkAttachment{}}
			for name, g := range again {
				Eventually(func(g2 Gomega) {
					g2.Expect(k8sClient.Get(ctx, key(name), g)).To(Succeed())
					g2.Expect(g.GetUID()).NotTo(Equal(lost["web.e1.eth0"].GetUID()))
					g2.Expect(g.GetDeletionTimestamp()).NotTo(BeNil(), "it is made only to be released")
				}).Should(Succeed(), func() string {
					return fmt.Sprintf("%s, of the record %+v", name, instance.RecordOf(assignment(Default, 1)))
				})
			}
			Expect(instance.RecordOf(assignment(Default, 1))).To(HaveLen(2), "an entry goes only with a release")
			release()
			gone("web.e1." + string(vol.UID))
		})

		It("fences what is left once the cell is Lost and its exclusion confirmed", func() {
			m, vol := machine()
			active(1)
			cc := testenv.CreateCell(ctx, k8sClient, "dead-"+ns.Name, nil)
			place(cc)
			va := &runtimev1alpha1.VolumeAttachment{}
			Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			holdAsBroker(va)
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(instance.RecordOf(assignment(g, 1))).To(Equal([]instance.Subject{{VolumeUID: vol.UID, Pool: "dpool", UpToEpoch: 1 + w}}))
			}).Should(Succeed())
			loss := "loss-" + ns.Name
			testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
			Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion)) }).Should(Succeed())
			noFence(Default, "web.e1")
			hold(testenv.StepFence(poolEnforcer))
			testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonCellLost))
				g.Expect(f.Spec.Network).To(BeNil(), "the interface was released")
				g.Expect(f.Spec.Volumes).To(HaveLen(1))
				g.Expect(assignment(g, 1).Status.Delegation.RevokeReason).To(Equal(runtimev1alpha1.FenceReasonCellLost))
			}).Should(Succeed())
			release()
			gone()
		})
	})

	It("moves on when only its assignment is deleted: released, not fenced", func() {
		m, vol := machine()
		a := active(1)
		Expect(k8sClient.Delete(ctx, a)).To(Succeed())
		movedOn(m, vol, 1)
		noFence(Default, "web.e1")
	})

	It("lets go of base grants whose assignment is gone", func() {
		hold(testenv.StepRelease)
		m, _ := machine()
		a := active(1)
		annotate(m, "1")
		active(1 + w + 1)

		By("the ended assignment going while its grants are held")
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
			g.Expect(a.DeletionTimestamp).NotTo(BeNil())
			g.Expect(a.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerDelegation), "held by its grants")
			a.Finalizers = nil
			g.Expect(k8sClient.Update(ctx, a)).To(Succeed())
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), a).Should(Satisfy(apierrors.IsNotFound))
		release()
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.root"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("leaves its host to its cell", func() {
		m, _ := machine()
		active(1)
		cc := testenv.CreateCell(ctx, k8sClient, "hosts-"+ns.Name, nil, hostRange())
		place(cc)
		a := assignment(Default, 1)
		reports := func(t, reason string) *metav1ac.ConditionApplyConfiguration {
			return metav1ac.Condition().WithType(t).WithStatus(metav1.ConditionTrue).WithReason(reason).WithMessage("host " + host(1)).
				WithObservedGeneration(a.Generation).WithLastTransitionTime(metav1.Now())
		}
		asBroker("web.e1", runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(address(1)).
			WithState(runtimev1alpha1.InstanceStateRunning).
			WithExecution(runtimeac.InstanceExecution().WithEpoch(3)).
			WithConditions(reports(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
				reports(runtimev1alpha1.ConditionMigrationRequested, "HostDraining")))
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.ExecutionEpoch).To(Equal(int64(3)))
			g.Expect(got.Status.Host).To(Equal(host(1)))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(got.Status.Migration).To(BeNil())
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)).To(BeNil())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("its next assignment, which reports no execution yet")
		annotate(m, "1")
		active(1 + w + 1)
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.ExecutionEpoch).To(BeZero())
		}).Should(Succeed())
	})

	It("refuses to migrate to a host, and says why", func() {
		m, _ := machine()
		active(1)
		place(testenv.CreateCell(ctx, k8sClient, "live-"+ns.Name, nil))
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateHost: host(2)})
		expectMigration(m, computev1alpha1.ReasonBlocked, "which picks the host")
		Expect(assignment(Default, 1).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		Expect(epochOf(Default, m)).To(Equal(int64(1)))
	})

	It("is a matter of its class: any other Machine is recovered as before", func() {
		m := newMachine("small")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.DelegatedUpToEpoch).To(BeZero())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.DelegatedUpToEpoch).To(BeZero())
	})
})
