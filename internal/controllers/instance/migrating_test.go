// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance controller and migration", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// cell is the ComputeCell name, created if it does not exist yet: a
	// migration's cell hint is resolved to the cell's UID.
	cell := func(name string) runtimev1alpha1.CellObjectReference {
		cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if err := k8sClient.Create(ctx, cc); apierrors.IsAlreadyExists(err) {
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
		} else {
			Expect(err).NotTo(HaveOccurred())
		}
		return runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}
	}
	// cellRef is the apply configuration of cell(name).
	cellRef := func(name string) *runtimeac.CellObjectReferenceApplyConfiguration {
		c := cell(name)
		return runtimeac.CellObjectReference().WithName(c.Name).WithUID(c.UID)
	}

	// newMachine creates the Machine web of class with interface eth0 and the
	// volume data naming the Volume data, and waits for its epoch 1.
	newMachine := func(class string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
				Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"}}},
			},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		return m
	}
	// attempt is a migration as the lifecycle controller writes it.
	type attempt struct {
		mode       computev1alpha1.MigrationMode
		phase      computev1alpha1.MigrationPhase
		target     int64
		cell, host string
		// handedOff is the endpoint handed to the source.
		handedOff string
	}
	// migrate writes a under the lifecycle controller's migration manager; a
	// zero phase ends the attempt, keeping its last epoch.
	migrate := func(m *computev1alpha1.Machine, a attempt) {
		st := computeac.MachineMigrationStatus().WithLastAttemptEpoch(a.target).WithSourceEpoch(1)
		if a.phase != "" {
			st.WithTargetEpoch(a.target).WithPhase(a.phase).WithMode(a.mode).WithTrigger(computev1alpha1.MigrationTriggerManual)
			if a.mode == computev1alpha1.MigrationModeLive {
				st.WithAttemptID("attempt-" + strconv.FormatInt(a.target, 10))
			}
		}
		if a.cell != "" {
			st.WithTargetCell(a.cell)
		}
		if a.host != "" {
			st.WithTargetHost(a.host)
		}
		if a.handedOff != "" {
			st.WithHandedOff(a.handedOff)
		}
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithMigration(st))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle-migration"), client.ForceOwnership)).To(Succeed())
	}
	advanceTo := func(m *computev1alpha1.Machine, epoch int64) {
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(epoch))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}
	// placeSource places web.e1 on cell-a and reports it on host-1 of the
	// migration group g1, as the scheduler and the broker would.
	placeSource := func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		place := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(cellRef("cell-a")))
		Expect(k8sClient.Apply(ctx, place, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		report := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning).
			WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration).WithHostMigrationGroup("g1"))
		Expect(k8sClient.Status().Apply(ctx, report, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
	}
	// place reports name on host, as its cell does once it gave the instance a place.
	place := func(name, host string) {
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		report := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithHost(host).WithHostRef(runtimeac.HostReference().WithName(host).WithUID(types.UID("uid-" + host)).WithGeneration("x")))
		Expect(k8sClient.Status().Apply(ctx, report, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
	}
	// holdsAPlace waits until name exists, and checks that it only holds a place:
	// nothing is granted to it.
	holdsAPlace := func(name string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key(name), inst).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
			g.Expect(inst.Spec.Reservation).NotTo(BeNil())
			g.Expect(k8sClient.Get(ctx, key(name+".eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
			g.Expect(k8sClient.Get(ctx, key(name+".data"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
		}).WithTimeout(2 * time.Second).Should(Succeed())
		return inst
	}
	// release ends m's epoch 1 for a move, as the lifecycle controller does.
	release := func(m *computev1alpha1.Machine) {
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(1).WithRelease(
			computeac.MachineRelease().WithEpoch(1).WithReason(computev1alpha1.ReleaseReasonMigration).WithSince(metav1.Now())))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}
	// fence creates the Fence of m's epoch, as the lifecycle controller derives
	// it for an operator.
	fence := func(m *computev1alpha1.Machine, epoch int64) {
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		nets := &runtimev1alpha1.NetworkAttachmentList{}
		Expect(k8sClient.List(ctx, nets, client.InNamespace(ns.Name), client.MatchingLabels{
			runtimev1alpha1.LabelMachineUID: string(m.UID), runtimev1alpha1.LabelEpoch: strconv.FormatInt(epoch, 10),
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, lifecycle.FenceFor(got, epoch, runtimev1alpha1.FenceReasonManual, lifecycle.HostCut{}, nets.Items, nil))).To(Succeed())
	}
	gone := func(obj client.Object, name string) {
		Eventually(k8sClient.Get).WithArguments(ctx, key(name), obj).Should(Satisfy(apierrors.IsNotFound), name)
	}

	BeforeEach(func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "small"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		if err := k8sClient.Create(ctx, class); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "migrating-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "data"},
			Spec:       storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")},
		})).To(Succeed())
	})

	It("holds a place for a live target once the source's group is known, grants to it in MigrationTarget mode once it has one, flips it Active at the advance, and prunes the source only once the migration ends", func() {
		m := newMachine("small")
		source := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.data"), source)).To(Succeed())
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhasePreparing, target: 2, host: "host-9"})
		Consistently(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).WithTimeout(2*time.Second).
			Should(Satisfy(apierrors.IsNotFound), "nothing is expanded before the source's migration group is known")

		placeSource()
		Expect(holdsAPlace("web.e2").Spec.Role).To(Equal(runtimev1alpha1.RoleMigrationTarget))
		place("web.e2", "host-9")
		target := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e2"), target)).To(Succeed())
			g.Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleMigrationTarget))
			g.Expect(target.Spec.Reservation).To(BeNil(), "it has its place")
			g.Expect(target.Spec.MigrationGroup).To(Equal("g1"))
			g.Expect(*target.Spec.PreviousCellRef).To(Equal(cell("cell-a")), "the source's cell, without a cell hint")
			g.Expect(target.Spec.TargetHostRef.Name).To(Equal("host-9"))
			g.Expect(target.Spec.Migration).NotTo(BeNil())
			g.Expect(target.Spec.Migration.ReceiveAttemptID).To(Equal("attempt-2"), "the attempt it receives, from the Machine's status")
			g.Expect(target.Spec.Class.Name).To(Equal("small"))
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeMigrationTarget))
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e2.data"), va)).To(Succeed())
			g.Expect(va.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeMigrationTarget))
			g.Expect(va.Spec.Epoch).To(BeNumerically(">", source.Spec.Epoch), "above the source's volume epoch: a dual hold")
		}).Should(Succeed())
		targetVA := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e2.data"), targetVA)).To(Succeed())
		Consistently(func(g Gomega) {
			inst, va := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.UID).To(Equal(target.UID), "the live target is kept, never pruned and expanded anew")
			g.Expect(inst.DeletionTimestamp).To(BeNil())
			g.Expect(k8sClient.Get(ctx, key("web.e2.data"), va)).To(Succeed())
			g.Expect(va.UID).To(Equal(targetVA.UID))
			g.Expect(va.Spec.Epoch).To(Equal(targetVA.Spec.Epoch), "its volume epoch is taken once")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("switching over: the phase, then the epoch")
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseSwitchingOver, target: 2})
		advanceTo(m, 2)
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e2"), target)).To(Succeed())
			g.Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleActive))
			g.Expect(target.Spec.MigrationGroup).To(Equal("g1"), "kept from its first expansion")
			g.Expect(target.Spec.Migration.ReceiveAttemptID).To(Equal("attempt-2"), "kept once Active: its promotion names it")
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeActive))
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e2.data"), va)).To(Succeed())
			g.Expect(va.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeActive))
		}).Should(Succeed())
		Consistently(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).WithTimeout(2*time.Second).
			Should(Succeed(), "the source stays until the migration ends")

		By("ending the migration")
		migrate(m, attempt{target: 2})
		gone(&runtimev1alpha1.MachineInstance{}, "web.e1")
		gone(&runtimev1alpha1.NetworkAttachment{}, "web.e1.eth0")
	})

	It("deletes a rolled-back target and every epoch above the current one but a live target", func() {
		m := newMachine("small")
		placeSource()
		cell("cell-b") // the hint names an existing cell
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseMigrating, target: 2, cell: "cell-b"})
		Eventually(func(g Gomega) {
			target := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), target)).To(Succeed())
			g.Expect(*target.Spec.PreviousCellRef).To(Equal(cell("cell-b")), "the cell hint, by name and UID")
		}).Should(Succeed())

		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseRollingBack, target: 2})
		gone(&runtimev1alpha1.MachineInstance{}, "web.e2")
		gone(&runtimev1alpha1.NetworkAttachment{}, "web.e2.eth0")
		gone(&runtimev1alpha1.VolumeAttachment{}, "web.e2.data")
		Expect(k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{})).To(Succeed())
	})

	It("keeps a target a rollback handed off until the source's outcome is known, then deletes it", func() {
		m := newMachine("small")
		placeSource()
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseMigrating, target: 2, handedOff: "fake://web.e2"})
		target := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), target).Should(Succeed())
		place("web.e2", "host-2")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Succeed())

		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseRollingBack, target: 2, handedOff: "fake://web.e2"})
		Consistently(func(g Gomega) {
			for _, obj := range []client.Object{
				&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web.e2"}},
				&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.eth0"}},
				&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.data"}},
			} {
				g.Expect(k8sClient.Get(ctx, key(obj.GetName()), obj)).To(Succeed())
				g.Expect(obj.GetDeletionTimestamp()).To(BeNil(), "%s: the transfer may have succeeded", obj.GetName())
			}
		}).WithTimeout(2 * time.Second).Should(Succeed())
		Expect(target.UID).To(Equal(func() types.UID {
			got := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key("web.e2"), got)).To(Succeed())
			return got.UID
		}()))

		By("the source reporting its outcome: the lifecycle controller clears handedOff")
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseRollingBack, target: 2})
		gone(&runtimev1alpha1.MachineInstance{}, "web.e2")
		gone(&runtimev1alpha1.NetworkAttachment{}, "web.e2.eth0")
		gone(&runtimev1alpha1.VolumeAttachment{}, "web.e2.data")
	})

	It("holds a place for an offline migration's target, stops the source only then, gives the power back on a rollback, and grants to the target once the epoch reaches it", func() {
		inherited := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		Expect(k8sClient.Create(ctx, inherited)).To(Succeed())
		m := newMachine(inherited.Name)
		placeSource()
		power := func(g Gomega, name string) runtimev1alpha1.Power {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
			return inst.Spec.Power
		}
		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhasePreparing, target: 2})
		first := holdsAPlace("web.e2")
		Expect(first.Spec.Role).To(Equal(runtimev1alpha1.RoleActive), "no live target")
		Expect(first.Spec.Power).To(Equal(runtimev1alpha1.PowerOn), "the next run's power is the Machine's")
		Expect(power(Default, "web.e1")).To(Equal(runtimev1alpha1.PowerOn), "the source runs until there is a place")
		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhaseStopping, target: 2})
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Spec.Power).To(BeEmpty(), "the Machine's own power is untouched")
		for _, mf := range got.ManagedFields {
			Expect(ownsSpecPower(mf)).To(BeFalse(), "no manager owns the Machine's spec.power: %s", mf.Manager)
		}

		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhaseRollingBack, target: 2})
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOn))
		gone(&runtimev1alpha1.MachineInstance{}, "web.e2")
		migrate(m, attempt{target: 2})

		By("a second attempt, past the burned epoch 2, whose class the MachineClass no longer has")
		cell("cell-b") // the hint names an existing cell
		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhasePreparing, target: 3, cell: "cell-b", host: "host-9"})
		next := holdsAPlace("web.e3")
		Expect(next.Spec.Class.Name).To(Equal(inherited.Name))
		Expect(*next.Spec.PreviousCellRef).To(Equal(cell("cell-b")))
		Expect(next.Spec.TargetHostRef.Name).To(Equal("host-9"))
		place("web.e3", "host-9")
		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhaseStopping, target: 3, cell: "cell-b", host: "host-9"})
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))
		Expect(k8sClient.Delete(ctx, inherited)).To(Succeed())
		keptOff := func(g Gomega) {
			g.Expect(power(g, "web.e1")).To(Equal(runtimev1alpha1.PowerOff))
		}

		By("releasing the source's epoch: its grants go, and the place stays")
		Consistently(keptOff).WithTimeout(2 * time.Second).Should(Succeed())
		release(m)
		gone(&runtimev1alpha1.NetworkAttachment{}, "web.e1.eth0")
		gone(&runtimev1alpha1.VolumeAttachment{}, "web.e1.data")
		Expect(holdsAPlace("web.e3").UID).To(Equal(next.UID))

		By("advancing: the target gets its grants")
		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhaseSwitchingOver, target: 3, cell: "cell-b", host: "host-9"})
		advanceTo(m, 3)
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e3"), inst)).To(Succeed())
			g.Expect(inst.UID).To(Equal(next.UID), "the one that has the place")
			g.Expect(inst.Spec.Reservation).To(BeNil())
			g.Expect(inst.Spec.Role).To(Equal(runtimev1alpha1.RoleActive))
			g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOn), "the new epoch boots fresh with the Machine's own power")
			g.Expect(inst.Spec.Class.Name).To(Equal(inherited.Name), "kept from when it got its place")
			g.Expect(*inst.Spec.PreviousCellRef).To(Equal(cell("cell-b")))
			g.Expect(inst.Spec.TargetHostRef.Name).To(Equal("host-9"))
			na, va := &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e3.eth0"), na)).To(Succeed())
			g.Expect(na.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeActive))
			g.Expect(k8sClient.Get(ctx, key("web.e3.data"), va)).To(Succeed())
			g.Expect(va.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeActive))
		}).Should(Succeed())
		gone(&runtimev1alpha1.MachineInstance{}, "web.e1")
	})

	It("asks for the place what the source's Ready grants say", func() {
		m := newMachine("small")
		placeSource()
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).WithStatus(
			runtimeac.NetworkAttachmentStatus().WithPhase(runtimev1alpha1.GrantPhaseReady).
				WithAllowedTopology(metav1ac.LabelSelector().WithMatchLabels(map[string]string{"rack": "r1"}))),
			client.FieldOwner("test-provider"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			// The controller's cache is no older than its own copy of the grant's phase.
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhasePreparing, target: 2})
		inst := holdsAPlace("web.e2")
		Expect(inst.Spec.Reservation.Interfaces).To(ConsistOf(runtimev1alpha1.ReservedInterface{Name: "eth0", PluginRef: na.Spec.PluginRef,
			Selectors: na.Spec.Selectors, DeviceKinds: na.Spec.DeviceKinds, AllowedTopology: na.Status.AllowedTopology}))
		Expect(inst.Spec.Interfaces).To(ConsistOf(runtimev1alpha1.InstanceInterface{Name: "eth0", AttachmentName: "web.e2.eth0"}))
		Expect(inst.Spec.Reservation.Volumes).To(BeEmpty(), "no provider answered for the volume yet: it gets its place with its grant")
		Expect(inst.Spec.Volumes).To(BeEmpty())
	})

	It("grants nothing more at a fenced epoch while a live target exists", func() {
		m := newMachine("small")
		placeSource()
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseMigrating, target: 2})
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())

		fence(m, 1)
		awaitFenced(ctx, m, 1)
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Spec.Interfaces = append(got.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
			g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		Consistently(k8sClient.Get).WithArguments(ctx, key("web.e1.eth1"), &runtimev1alpha1.NetworkAttachment{}).WithTimeout(2*time.Second).
			Should(Satisfy(apierrors.IsNotFound), "a grant made after the Fence was derived would not be cut off by it")
	})

	It("takes the cell to prefer from the source, not from a rolled-back target still terminating", func() {
		m := newMachine("small")
		placeSource()
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhasePreparing, target: 2})
		failed := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), failed).Should(Succeed())
		held := runtimeac.MachineInstance(failed.Name, ns.Name).WithUID(failed.UID).WithFinalizers(runtimev1alpha1.FinalizerBroker).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(cellRef("cell-b")))
		Expect(k8sClient.Apply(ctx, held, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		DeferCleanup(func() {
			// Only the hold goes: the cellRef is set once.
			release := runtimeac.MachineInstance(failed.Name, ns.Name).WithUID(failed.UID).
				WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(cellRef("cell-b")))
			Expect(client.IgnoreNotFound(k8sClient.Apply(ctx, release, client.FieldOwner("test-broker"), client.ForceOwnership))).To(Succeed())
		})

		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhaseRollingBack, target: 2})
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e2"), failed)).To(Succeed())
			g.Expect(failed.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())
		migrate(m, attempt{target: 2})
		migrate(m, attempt{mode: computev1alpha1.MigrationModeOffline, phase: computev1alpha1.MigrationPhaseSwitchingOver, target: 3})
		advanceTo(m, 3)
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e3"), inst)).To(Succeed())
			g.Expect(inst.Spec.PreviousCellRef).NotTo(BeNil())
			g.Expect(*inst.Spec.PreviousCellRef).To(Equal(cell("cell-a")), "the source's cell, not the failed target's")
		}).Should(Succeed())
	})

	It("copies the class's migration modes into the instance", func() {
		for name, mig := range map[string]*computev1alpha1.MachineClassMigration{
			"offline-only": {Modes: []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}},
			"never":        {},
		} {
			class := &computev1alpha1.MachineClass{
				ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-" + name},
				Spec: computev1alpha1.MachineClassSpec{
					Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
					Migration: mig,
				},
			}
			Expect(k8sClient.Create(ctx, class)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, class)
			Expect(k8sClient.Create(ctx, &computev1alpha1.Machine{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
				Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: class.Name}},
			})).To(Succeed())
		}
		m := newMachine("small")
		Eventually(func(g Gomega) {
			only, never, plain := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("offline-only.e1"), only)).To(Succeed())
			g.Expect(only.Spec.Class.Migration).To(Equal(&runtimev1alpha1.InstanceClassMigration{Modes: []runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeOffline}}))
			g.Expect(k8sClient.Get(ctx, key("never.e1"), never)).To(Succeed())
			g.Expect(never.Spec.Class.Migration).NotTo(BeNil(), "a class that never migrates keeps its stanza")
			g.Expect(never.Spec.Class.Migration.Modes).To(BeEmpty())
			g.Expect(k8sClient.Get(ctx, key(m.Name+".e1"), plain)).To(Succeed())
			g.Expect(plain.Spec.Class.Migration).To(BeNil(), "no stanza: Live and Offline")
		}).Should(Succeed())
	})

	It("projects the current epoch and prunes while the live target cannot be expanded", func() {
		m := newMachine("small")
		Expect(k8sClient.Create(ctx, &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: "an-earlier-web", runtimev1alpha1.LabelMachine: "web",
			}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("an-earlier-web")},
				Epoch:      2,
				Role:       runtimev1alpha1.RoleActive,
				Power:      runtimev1alpha1.PowerOn,
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			},
		})).To(Succeed())
		migrate(m, attempt{mode: computev1alpha1.MigrationModeLive, phase: computev1alpha1.MigrationPhasePreparing, target: 2})
		placeSource()
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Host).To(Equal("host-1"), "the source's status is projected though the target's name is held")
		}).Should(Succeed())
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
