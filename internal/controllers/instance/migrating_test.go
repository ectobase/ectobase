// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"encoding/json"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The whole moves, with the lifecycle controller, are in its own suite. Here an attempt is
// written by hand, step by step.
var _ = Describe("instance controller and a move", func() {
	ctx := context.Background()
	f := newFixture()

	const attemptID = "attempt-1"
	// attempt is a move as the lifecycle controller writes it.
	type attempt struct {
		mode      computev1alpha1.MigrationMode
		phase     computev1alpha1.MigrationPhase
		target    int64  // held, if it is the first
		handedOff string // the endpoint handed to the source
	}
	const live, offline = computev1alpha1.MigrationModeLive, computev1alpha1.MigrationModeOffline
	// migrate writes a; one without a phase is over, and its epochs stay burned: that of its
	// place, and of a live one also the range prepared for the other cell.
	migrate := func(m *computev1alpha1.Machine, a attempt) {
		GinkgoHelper()
		if a.target == 0 {
			a.target = held
		}
		last := a.target
		if a.mode == live {
			last += 1 + w
		}
		st := computeac.MachineMigrationStatus().WithLastAttemptEpoch(last).WithSourceEpoch(1)
		if a.phase != "" {
			st.WithTargetEpoch(a.target).WithPhase(a.phase).WithMode(a.mode).WithTrigger(computev1alpha1.MigrationTriggerManual)
			if a.mode == live {
				st.WithAttemptID(attemptID)
			}
		}
		if a.handedOff != "" {
			st.WithHandedOff(a.handedOff)
		}
		Expect(k8sClient.Status().Apply(ctx, computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithMigration(st)),
			client.FieldOwner("test-lifecycle-migration"), client.ForceOwnership)).To(Succeed())
	}
	// runs reports web.e1 on a host of the migration group g1.
	runs := func() {
		GinkgoHelper()
		f.reports(1, runtimeac.MachineInstanceStatus().WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning).
			WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration).WithHostMigrationGroup("g1"))
	}
	// placeAt waits for the instance that holds the next place at epoch, and checks that
	// nothing is granted to it. holdsAPlace is that of the first attempt.
	placeAt := func(epoch int64) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		var h *runtimev1alpha1.MachineInstance
		Eventually(func(g Gomega) { h = f.instanceAt(g, epoch) }).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, f.key(h.Name+".eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
			g.Expect(k8sClient.Get(ctx, f.key(h.Name+".root"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
		}).WithTimeout(holdsFor).Should(Succeed())
		Expect(h.Spec.Role).To(Equal(runtimev1alpha1.RoleReservation))
		Expect(h.Spec.Reservation).NotTo(BeNil())
		return h
	}
	holdsAPlace := func() *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		return placeAt(held)
	}
	power := func(epoch int64) func(Gomega) runtimev1alpha1.Power {
		return func(g Gomega) runtimev1alpha1.Power { return f.instanceAt(g, epoch).Spec.Power }
	}
	placeIsGone := func() {
		GinkgoHelper()
		Eventually(k8sClient.Get).WithArguments(ctx, f.key("web.e1002"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
	}

	It("holds a place for a live move once the source's group is known, prepares the range after it once that has a host, and keeps that range until the source's outcome is known", func() {
		m := f.started()
		cell, other := f.newCell("cell"), f.newCell("other")
		f.inCell(1, cell)
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhasePreparing})
		Consistently(k8sClient.Get).WithArguments(ctx, f.key("web.e1002"), &runtimev1alpha1.MachineInstance{}).WithTimeout(holdsFor).
			Should(Satisfy(apierrors.IsNotFound), "nothing is made before the source's migration group is known")
		runs()
		h := holdsAPlace()
		Expect(h.Spec.MigrationGroup).To(Equal("g1"))
		Expect(h.Spec.PreviousCellRef).To(Equal(cell), "the source's cell")
		Expect(k8sClient.Get(ctx, f.key("web.e1003"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound), "it has no place yet")

		f.inCell(held, other)
		f.reports(held, runtimeac.MachineInstanceStatus().WithHost("host-2").WithHostRef(hostRef("host-2")))
		p := f.activeAt(next)
		Expect(p.Spec.Role).To(Equal(runtimev1alpha1.RoleAssignment))
		Expect(p.Spec.MigrationGroup).To(Equal("g1"))
		Expect(p.Spec.Migration).To(HaveValue(HaveField("ReceiveAttemptID", attemptID)))
		Expect(p.Spec.Delegation.From.AssignmentUID).To(Equal(f.instanceAt(Default, 1).UID))
		Expect(f.status(Default, m).Epoch).To(Equal(int64(1)))

		By("its first run having a host, as it has before the source is told to send the guest: that holds the room")
		f.reports(next, runtimeac.MachineInstanceStatus().WithExecution(runtimeac.InstanceExecution().WithEpoch(next+1).WithHostRef(hostRef("host-2")).
			WithHandover(runtimeac.ExecutionHandover().WithAttemptID(attemptID).WithState(runtimev1alpha1.HandoverReceiving).WithEndpoint("fake://web"))))
		placeIsGone()

		By("rolling back after the hand-off: the guest may have arrived there")
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhaseMigrating, handedOff: "fake://web"})
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhaseRollingBack, handedOff: "fake://web"})
		f.stays(&runtimev1alpha1.MachineInstance{}, "web.e1003")
		f.stays(&runtimev1alpha1.VolumeAttachment{}, "web.e1003.root")
		f.stays(&runtimev1alpha1.NetworkAttachment{}, "web.e1003.eth0")

		By("the source reporting its outcome: the lifecycle controller clears handedOff")
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhaseRollingBack})
		f.goes(&runtimev1alpha1.NetworkAttachment{}, "web.e1003.eth0")
		f.goes(&runtimev1alpha1.VolumeAttachment{}, "web.e1003.root")
		f.goes(&runtimev1alpha1.MachineInstance{}, "web.e1003")
		f.stays(&runtimev1alpha1.MachineInstance{}, "web.e1")
		f.stays(&runtimev1alpha1.VolumeAttachment{}, "web.e1.root")
	})

	It("gives the range that a live move prepares the network that the guest has, also if the Machine names another one by now", func() {
		to := func(name string) *computev1alpha1.TypedObjectReference {
			return &computev1alpha1.TypedObjectReference{APIGroup: "test", Kind: "Network", Name: name}
		}
		m := f.started(func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.Ref = to("a") })
		f.inCell(1, f.newCell("cell"))
		runs()
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Interfaces[0].Attachment.Ref = to("b") })
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhasePreparing})
		holdsAPlace()
		f.inCell(held, f.newCell("other"))
		f.reports(held, runtimeac.MachineInstanceStatus().WithHost("host-2").WithHostRef(hostRef("host-2")))
		f.activeAt(next)
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, f.key("web.e1003.eth0"), na)).To(Succeed())
		Expect(na.Spec.BackendRef.Name).To(Equal("a"))

		By("the guest having moved there")
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhaseSwitchingOver})
		f.advance(m, next)
		Eventually(func(g Gomega) {
			g.Expect(f.condition(g, m, computev1alpha1.ConditionNetworkChangePending).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(f.status(g, m).Epoch).To(Equal(next))
		}).Should(Succeed())
		f.stays(na, "web.e1003.eth0")
		Expect(na.Spec.BackendRef.Name).To(Equal("a"))
	})

	It("lets an interface that is added during a live move wait for its end, and the move goes on", func() {
		m := f.started()
		f.inCell(1, f.newCell("cell"))
		runs()
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhasePreparing})
		holdsAPlace()
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth1", f.plugin)) })
		Eventually(func(g Gomega) {
			c := f.condition(g, m, computev1alpha1.ConditionNetworkReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAttachmentNotPrepared))
			g.Expect(c.Message).To(ContainSubstring("eth1"))
		}).Should(Succeed())
		f.inCell(held, f.newCell("other"))
		f.reports(held, runtimeac.MachineInstanceStatus().WithHost("host-2").WithHostRef(hostRef("host-2")))
		Expect(f.activeAt(next).Spec.Interfaces).To(HaveLen(1), "the range of the other cell is prepared all the same")
		Expect(f.status(Default, m).InterfacesUpToEpoch).To(BeZero())

		By("the guest having moved there, and the move being over")
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhaseSwitchingOver})
		f.advance(m, next)
		migrate(m, attempt{mode: live})
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, f.key("web.e1003.eth1"), na).Should(Succeed())
		Expect(na.Spec.Epoch).To(Equal(next+w+1), "above the range that the Machine went to")
		Expect(f.status(Default, m).InterfacesUpToEpoch).To(Equal(next + 2*w + 1))
	})

	It("holds a place for an offline move, stops the source only then, gives the power back on a rollback, and keeps the place until the next range has a host", func() {
		class := f.class("moved-"+f.ns.Name, nil)
		m := f.started(func(m *computev1alpha1.Machine) { m.Spec.MachineClassRef.Name = class.Name })
		cell, other := f.newCell("cell"), f.newCell("other")
		f.inCell(1, cell)
		runs()
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhasePreparing})
		h := holdsAPlace()
		Expect(h.Spec.PreviousCellRef).To(Equal(cell))
		Expect(h.Spec.Power).To(Equal(runtimev1alpha1.PowerOn), "the next run's power is the Machine's")
		Expect(power(1)(Default)).To(Equal(runtimev1alpha1.PowerOn), "the source runs until there is a place")
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhaseStopping})
		Eventually(power(1)).Should(Equal(runtimev1alpha1.PowerOff))
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Spec.Power).To(BeEmpty(), "the Machine's own power is untouched")
		for _, mf := range got.ManagedFields {
			Expect(ownsSpecPower(mf)).To(BeFalse(), "no manager owns the Machine's spec.power: %s", mf.Manager)
		}
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhaseRollingBack})
		Eventually(power(1)).Should(Equal(runtimev1alpha1.PowerOn))
		placeIsGone()

		By("a second attempt, to a cell, whose class is gone by then")
		const again = held + 1 // the epoch after the first attempt's
		migrate(m, attempt{})
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhasePreparing, target: again})
		h = placeAt(again)
		Expect(h.Spec.Class.Name).To(Equal(class.Name))
		Expect(h.Spec.PreviousCellRef).To(Equal(cell), "the source's cell")
		f.inCell(again, other)

		By("going on at the next range")
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhaseSwitchingOver, target: again})
		f.advance(m, again+1)
		a := f.activeAt(again + 1)
		Expect(a.Spec.Power).To(Equal(runtimev1alpha1.PowerOn), "it boots with the Machine's own power")
		Expect(a.Spec.Class).To(Equal(h.Spec.Class))
		Expect(a.Spec.PreviousCellRef).To(Equal(other), "where its place is held")
		f.stays(&runtimev1alpha1.MachineInstance{}, h.Name)
		f.reports(again+1, runtimeac.MachineInstanceStatus().WithExecution(runtimeac.InstanceExecution().WithEpoch(again+2).WithHostRef(hostRef("host-2"))))
		Eventually(k8sClient.Get).WithArguments(ctx, f.key(h.Name), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("asks for the place what the source's Ready grants say", func() {
		m := f.started()
		f.inCell(1, f.newCell("cell"))
		runs()
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, f.key("web.e1.eth0"), na)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(
			runtimeac.NetworkAttachmentStatus().WithPhase(runtimev1alpha1.GrantPhaseReady).
				WithAllowedTopology(metav1ac.LabelSelector().WithMatchLabels(map[string]string{"rack": "r1"}))),
			client.FieldOwner("test-provider"), client.ForceOwnership)).To(Succeed())
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, f.key("web.e1.root"), va)).To(Succeed())
		Expect(va.Status.Phase).NotTo(Equal(runtimev1alpha1.GrantPhaseReady))
		// The controller's cache has the phase once a later change of the Machine shows on
		// the assignment, as both come by the same watches in this order.
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhasePreparing})
		h := holdsAPlace()
		Expect(h.Spec.Reservation.Interfaces).To(ConsistOf(runtimev1alpha1.ReservedInterface{Name: "eth0", PluginRef: na.Spec.PluginRef,
			Selectors: na.Spec.Selectors, DeviceKinds: na.Spec.DeviceKinds, AllowedTopology: na.Status.AllowedTopology}))
		Expect(h.Spec.Interfaces).To(ConsistOf(runtimev1alpha1.InstanceInterface{Name: "eth0", AttachmentName: "web.e1002.eth0"}))
		Expect(h.Spec.Reservation.Volumes).To(BeEmpty(), "no provider answered for the volume yet")
		Expect(h.Spec.Volumes).To(BeEmpty())
	})

	It("takes the cell to prefer from the source, not from a place still terminating", func() {
		m := f.started()
		cell, other := f.newCell("cell"), f.newCell("other")
		f.inCell(1, cell)
		runs()
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhasePreparing})
		h := holdsAPlace()
		f.inCell(held, other)
		Eventually(func(g Gomega) { // its agent holds it
			h = f.instanceAt(g, held)
			h.Finalizers = append(h.Finalizers, runtimev1alpha1.FinalizerCellAgent)
			g.Expect(k8sClient.Update(ctx, h)).To(Succeed())
		}).Should(Succeed())
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhaseRollingBack})
		Eventually(func(g Gomega) { g.Expect(f.instanceAt(g, held).DeletionTimestamp).NotTo(BeNil()) }).Should(Succeed())
		migrate(m, attempt{})
		f.advance(m, next)
		Expect(f.activeAt(next).Spec.PreviousCellRef).To(Equal(cell), "the source's cell, not that of the place given up")
		f.letGo(h)
	})

	It("projects the current epoch while the name of the next place is taken", func() {
		m := f.started()
		Expect(k8sClient.Create(ctx, &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: f.ns.Name, Name: "web.e1002", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: "an-earlier-web", runtimev1alpha1.LabelMachine: "web",
			}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "an-earlier-web"}, Epoch: held,
				Role: runtimev1alpha1.RoleReservation, Class: runtimev1alpha1.InstanceClass{Name: "small"}, Reservation: &runtimev1alpha1.InstanceReservation{}},
		})).To(Succeed())
		migrate(m, attempt{mode: live, phase: computev1alpha1.MigrationPhasePreparing})
		runs()
		Eventually(func(g Gomega) { g.Expect(f.status(g, m).Host).To(Equal("host-1")) }).Should(Succeed())
	})

	It("lets a place go also once its Machine is gone", func() {
		m := f.started()
		f.inCell(1, f.newCell("cell"))
		runs()
		migrate(m, attempt{mode: offline, phase: computev1alpha1.MigrationPhasePreparing})
		h := holdsAPlace()
		Expect(h.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerGrants), "from its create")
		// It goes without a pass that sees it being deleted, which would delete the place.
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.SetFinalizers(nil)
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		f.remove(m)
		Expect(k8sClient.Delete(ctx, h)).To(Succeed()) // the garbage collector's part
		placeIsGone()
	})
})

// ownsSpecPower reports whether mf owns a Machine's spec.power.
func ownsSpecPower(mf metav1.ManagedFieldsEntry) bool {
	if mf.FieldsV1 == nil {
		return false
	}
	var fields map[string]map[string]any
	if err := json.Unmarshal(mf.FieldsV1.GetRawBytes(), &fields); err != nil {
		return false
	}
	_, ok := fields["f:spec"]["f:power"]
	return ok
}
