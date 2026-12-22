// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance controller", func() {
	ctx := context.Background()

	var (
		ns *corev1.Namespace
		m  *computev1alpha1.Machine
	)

	key := func(name string) client.ObjectKey {
		return client.ObjectKey{Namespace: ns.Name, Name: name}
	}

	updateMachine := func(mutate func(*computev1alpha1.Machine)) {
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			mutate(m)
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
	}

	ensureClass := func(name, cpu string) {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse(cpu),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		if err := k8sClient.Create(ctx, class); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	}

	newVolume := func(name string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		return vol
	}

	// newMachineWithVolume creates a Machine of class small whose only volume,
	// "data", names the given Volume.
	newMachineWithVolume := func(name, volume string) *computev1alpha1.Machine {
		machine := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: volume}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, machine)).To(Succeed())
		return machine
	}

	volumesReady := func(g Gomega, machine string) *metav1.Condition {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, key(machine), got)).To(Succeed())
		c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesReady)
		g.Expect(c).NotTo(BeNil())
		return c
	}

	volumeEpoch := func(name string) int64 {
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
		return vol.Status.AttachmentEpoch
	}

	hasAttachment := func(name string) bool {
		return k8sClient.Get(ctx, key(name), &runtimev1alpha1.VolumeAttachment{}) == nil
	}

	BeforeEach(func() {
		ensureClass("small", "1")

		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		newVolume("web-0-root")

		m = &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-0"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Interfaces: []computev1alpha1.MachineInterface{
					{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
					{Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
				},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "web-0-root"}},
					{Name: "scratch", EmptyDisk: &computev1alpha1.EmptyDiskSource{}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
	})

	It("expands a Machine into its epoch-1 instance and grants", func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())
		Expect(inst.Spec.Epoch).To(Equal(int64(1)))
		Expect(inst.Spec.Class.Name).To(Equal("small"))
		Expect(inst.Spec.Class.Resources.Cpu().String()).To(Equal("1"))
		Expect(inst.Spec.MachineRef.UID).To(Equal(m.UID))
		Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMachineUID, string(m.UID)))
		Expect(metav1.IsControlledBy(inst, m)).To(BeTrue())

		for _, name := range []string{"web-0.e1.eth0", "web-0.e1.eth1"} {
			na := &runtimev1alpha1.NetworkAttachment{}
			Eventually(k8sClient.Get).WithArguments(ctx, key(name), na).Should(Succeed())
			Expect(na.Spec.ClassName).To(Equal("evpn"))
			Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, "evpn"))
			Expect(metav1.IsControlledBy(na, inst)).To(BeTrue())
		}

		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.root"), va).Should(Succeed())
		Expect(va.Spec.VolumeRef.Name).To(Equal("web-0-root"))
		Expect(metav1.IsControlledBy(va, inst)).To(BeTrue())
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key("web-0-root"), vol)).To(Succeed())
		Expect(va.Spec.Epoch).To(Equal(int64(1)), "a fresh Volume's first epoch")
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(vol.UID)))
		Expect(va.Labels).NotTo(HaveKey(storagev1alpha1.LabelVolumePool), "the Volume is not placed")
		Expect(vol.Status.AttachmentEpoch).To(Equal(int64(1)))
		Eventually(func(g Gomega) {
			g.Expect(volumesReady(g, "web-0").Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
		Expect(k8sClient.Get(ctx, key("web-0.e1.scratch"), &runtimev1alpha1.VolumeAttachment{})).
			To(Satisfy(apierrors.IsNotFound), "emptyDisk volumes get no grant")

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
		}).Should(Succeed())
	})

	It("owns the instance spec under its field manager", func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())

		var entry *metav1.ManagedFieldsEntry
		for i := range inst.ManagedFields {
			if inst.ManagedFields[i].Manager == instance.FieldManager {
				entry = &inst.ManagedFields[i]
			}
		}
		Expect(entry).NotTo(BeNil(), "no managedFields entry for %s", instance.FieldManager)
		Expect(entry.Operation).To(Equal(metav1.ManagedFieldsOperationApply))
		Expect(entry.FieldsV1.GetRawString()).To(ContainSubstring(`"f:spec"`))
	})

	It("re-creates a deleted grant", func() {
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth0"), na).Should(Succeed())
		oldUID := na.UID

		Expect(k8sClient.Delete(ctx, na)).To(Succeed())

		Eventually(func(g Gomega) {
			fresh := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.eth0"), fresh)).To(Succeed())
			g.Expect(fresh.UID).NotTo(Equal(oldUID))
		}).Should(Succeed())
	})

	It("prunes the grant of a removed interface and keeps the rest", func() {
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth1"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

		updateMachine(func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = m.Spec.Interfaces[:1]
		})

		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth1"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound))
		Consistently(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Interfaces).To(HaveLen(1))
		}).Should(Succeed())
	})

	It("leaves fields owned by other managers untouched", func() {
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())

		By("letting a different field manager (standing in for the scheduler) set cellRef")
		placement := runtimeac.MachineInstance("web-0.e1", ns.Name).
			WithSpec(runtimeac.MachineInstanceSpec().
				WithCellRef(runtimeac.CellObjectReference().WithName("cell-a").WithUID("cell-a-uid")))
		Expect(k8sClient.Apply(ctx, placement, client.FieldOwner("test-scheduler"))).To(Succeed())

		By("forcing a reconcile that rewrites the instance spec")
		updateMachine(func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: "eth2", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
		})
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth2"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Interfaces).To(HaveLen(3))
		}).Should(Succeed())
		Expect(inst.Spec.CellRef).NotTo(BeNil())
		Expect(*inst.Spec.CellRef).To(Equal(runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}))
	})

	It("keeps the class resolved at expansion when the MachineClass changes", func() {
		className := ns.Name
		ensureClass(className, "1")
		sized := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "sized"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: className}},
		}
		Expect(k8sClient.Create(ctx, sized)).To(Succeed())

		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("sized.e1"), inst).Should(Succeed())
		Expect(inst.Spec.Class.Resources.Cpu().String()).To(Equal("1"))

		Eventually(func(g Gomega) {
			class := &computev1alpha1.MachineClass{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: className}, class)).To(Succeed())
			class.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("4")
			g.Expect(k8sClient.Update(ctx, class)).To(Succeed())
		}).Should(Succeed())

		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("sized.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Class.Resources.Cpu().String()).To(Equal("1"))
		}, 2*time.Second, 200*time.Millisecond).Should(Succeed())
	})

	It("waits for a missing MachineClass and expands once it exists", func() {
		className := ns.Name + "-late"
		late := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "late"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: className}},
		}
		Expect(k8sClient.Create(ctx, late)).To(Succeed())
		Consistently(k8sClient.Get).WithArguments(ctx, key("late.e1"), &runtimev1alpha1.MachineInstance{}).
			WithTimeout(2 * time.Second).Should(Satisfy(apierrors.IsNotFound))

		ensureClass(className, "2")
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("late.e1"), inst).Should(Succeed())
		Expect(inst.Spec.Class.Resources.Cpu().String()).To(Equal("2"))
	})

	It("does not adopt the instance of an earlier incarnation", func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())
		oldUID := m.UID

		By("deleting the Machine; envtest has no garbage collector, so its instance stays")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}).
			Should(Satisfy(apierrors.IsNotFound))

		By("re-creating a Machine with the same name")
		m2 := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-0"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Interfaces: []computev1alpha1.MachineInterface{
					{Name: "eth9", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, m2)).To(Succeed())

		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.MachineRef.UID).To(Equal(oldUID), "old instance must not be adopted")
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.eth9"), &runtimev1alpha1.NetworkAttachment{})).
				To(Satisfy(apierrors.IsNotFound))
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m2), m2)).To(Succeed())
			g.Expect(m2.Status.Epoch).To(BeZero())
		}, 3*time.Second, 200*time.Millisecond).Should(Succeed())

		By("once the old instance is gone, the new Machine is expanded")
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
		Eventually(func(g Gomega) {
			fresh := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), fresh)).To(Succeed())
			g.Expect(fresh.Spec.MachineRef.UID).To(Equal(m2.UID))
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth9"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
	})

	It("copies the Machine's power into the instance, defaulting to On", func() {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())
		Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOn))

		updateMachine(func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
		}).Should(Succeed())
	})

	It("projects the current instance's state and host onto the Machine", func() {
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.State).To(Equal(computev1alpha1.MachineStatePending))
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
		}).Should(Succeed())

		By("reporting, as the broker would, a running instance on a host")
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1"), inst).Should(Succeed())
		report := runtimeac.MachineInstance(inst.Name, inst.Namespace).
			WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().
				WithHost("host-1").
				WithState(runtimev1alpha1.InstanceStateRunning))
		Expect(k8sClient.Status().Apply(ctx, report, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
			g.Expect(m.Status.Host).To(Equal("host-1"))
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
		}).Should(Succeed())

		By("reporting the instance stopped and off its host")
		report = runtimeac.MachineInstance(inst.Name, inst.Namespace).
			WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().
				WithHost("").
				WithState(runtimev1alpha1.InstanceStateStopped))
		Expect(k8sClient.Status().Apply(ctx, report, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.State).To(Equal(computev1alpha1.MachineStateStopped))
			g.Expect(m.Status.Host).To(BeEmpty(), "a host the instance no longer reports is cleared")
		}).Should(Succeed())
	})

	It("takes each attachment's epoch from its Volume's counter, keeps it, and never reuses one", func() {
		vol := newVolume("db-data")
		counter := storageac.Volume(vol.Name, ns.Name).WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(4))
		Expect(k8sClient.Status().Apply(ctx, counter, client.FieldOwner("test"), client.ForceOwnership)).To(Succeed())
		db := newMachineWithVolume("db", vol.Name)

		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("db.e1.data"), va).Should(Succeed())
		Expect(va.Spec.Epoch).To(Equal(int64(5)), "the Volume's next epoch, not the Machine's")
		Expect(volumeEpoch(vol.Name)).To(Equal(int64(5)))

		By("reconciling the Machine again, which keeps the attachment's epoch")
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(db), db)).To(Succeed())
			db.Spec.Power = computev1alpha1.PowerOff
			g.Expect(k8sClient.Update(ctx, db)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("db.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			got := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("db.e1.data"), got)).To(Succeed())
			g.Expect(got.Spec.Epoch).To(Equal(int64(5)))
			g.Expect(volumeEpoch(vol.Name)).To(Equal(int64(5)))
		}, 2*time.Second, 200*time.Millisecond).Should(Succeed())

		By("deleting the attachment, whose re-creation takes the next epoch")
		Expect(k8sClient.Delete(ctx, va)).To(Succeed())
		Eventually(func(g Gomega) {
			fresh := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("db.e1.data"), fresh)).To(Succeed())
			g.Expect(fresh.UID).NotTo(Equal(va.UID))
			g.Expect(fresh.Spec.Epoch).To(Equal(int64(6)))
		}).Should(Succeed())
	})

	It("lets only one Machine attach a Volume, and the other once the holder is gone", func() {
		vol := newVolume("shared")
		a := newMachineWithVolume("a", vol.Name)
		b := newMachineWithVolume("b", vol.Name)

		var winner, loser *computev1alpha1.Machine
		Eventually(func(g Gomega) {
			aHas, bHas := hasAttachment("a.e1.data"), hasAttachment("b.e1.data")
			g.Expect(aHas || bHas).To(BeTrue())
			g.Expect(aHas && bHas).To(BeFalse(), "two Machines attach one Volume")
			winner, loser = a, b
			if bHas {
				winner, loser = b, a
			}
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			c := volumesReady(g, loser.Name)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeInUse))
			g.Expect(c.Message).To(ContainSubstring("Machine " + winner.Name))
		}).Should(Succeed())
		Consistently(hasAttachment).WithArguments(loser.Name + ".e1.data").WithTimeout(2 * time.Second).Should(BeFalse())

		By("holding the holder's attachment, as its host and backend would while they let it go")
		held := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key(winner.Name+".e1.data"), held)).To(Succeed())
		held.Finalizers = append(held.Finalizers, "test.ectobase.dev/hold")
		Expect(k8sClient.Update(ctx, held)).To(Succeed())

		By("deleting the holder and, as envtest runs no garbage collector, its attachment")
		Expect(k8sClient.Delete(ctx, winner)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(winner), &computev1alpha1.Machine{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Delete(ctx, held)).To(Succeed())

		By("keeping the other off the Volume until the holder's attachment is gone")
		Eventually(func(g Gomega) {
			c := volumesReady(g, loser.Name)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeInUse))
			g.Expect(c.Message).To(ContainSubstring("Machine " + winner.Name + " (releasing it)"))
		}).Should(Succeed())
		Consistently(hasAttachment).WithArguments(loser.Name + ".e1.data").WithTimeout(2 * time.Second).Should(BeFalse())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(held), held)).To(Succeed())
			held.Finalizers = nil
			g.Expect(k8sClient.Update(ctx, held)).To(Succeed())
		}).Should(Succeed())

		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key(loser.Name+".e1.data"), va).Should(Succeed())
		Expect(va.Spec.Epoch).To(Equal(int64(2)), "the next holder takes the next epoch")
		Eventually(func(g Gomega) {
			g.Expect(volumesReady(g, loser.Name).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("reports a missing Volume, expands the rest, and attaches the Volume once it exists", func() {
		late := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "late"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Interfaces: []computev1alpha1.MachineInterface{
					{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}},
				},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "late-data"}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, late)).To(Succeed())

		Eventually(k8sClient.Get).WithArguments(ctx, key("late.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		Eventually(func(g Gomega) {
			c := volumesReady(g, "late")
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeNotFound))
		}).Should(Succeed())
		Consistently(hasAttachment).WithArguments("late.e1.data").WithTimeout(2 * time.Second).Should(BeFalse())

		newVolume("late-data")
		Eventually(hasAttachment).WithArguments("late.e1.data").Should(BeTrue())
		Eventually(func(g Gomega) {
			g.Expect(volumesReady(g, "late").Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("releases an attachment of a Volume re-created under its name, and attaches the new one", func() {
		// An unplaced Volume (NoFit) never gets the volumeprovider's
		// finalizer, so deleting it removes it while its attachment exists.
		old := newVolume("redo")
		newMachineWithVolume("redo", old.Name)
		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("redo.e1.data"), va).Should(Succeed())
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(old.UID)))

		By("holding the attachment, so its release can be watched")
		va.Finalizers = append(va.Finalizers, "test.ectobase.dev/hold")
		Expect(k8sClient.Update(ctx, va)).To(Succeed())

		By("deleting the Volume and re-creating it under its name")
		Expect(k8sClient.Delete(ctx, old)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("redo"), &storagev1alpha1.Volume{}).Should(Satisfy(apierrors.IsNotFound))
		fresh := newVolume("redo")

		Eventually(func(g Gomega) {
			c := volumesReady(g, "redo")
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeReleasing))
			held := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("redo.e1.data"), held)).To(Succeed())
			g.Expect(held.DeletionTimestamp).NotTo(BeNil(), "the attachment of the gone Volume is deleted")
		}).Should(Succeed())

		By("letting the old attachment go")
		Eventually(func(g Gomega) {
			held := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("redo.e1.data"), held)).To(Succeed())
			held.Finalizers = nil
			g.Expect(k8sClient.Update(ctx, held)).To(Succeed())
		}).Should(Succeed())

		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("redo.e1.data"), got)).To(Succeed())
			g.Expect(got.UID).NotTo(Equal(va.UID))
			g.Expect(got.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(fresh.UID)))
			g.Expect(got.Spec.Epoch).To(Equal(int64(1)), "the new Volume's first epoch")
			g.Expect(volumesReady(g, "redo").Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("labels the attachment with its Volume's pool, and names the pool its storage provider, once the Volume is placed", func() {
		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.root"), va).Should(Succeed())
		Expect(va.Labels).NotTo(HaveKey(storagev1alpha1.LabelVolumePool))
		Expect(va.Spec.StorageProviderRef).To(BeNil(), "the Volume is not placed")
		pool := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: "vpool-a"}}
		if err := k8sClient.Create(ctx, pool); apierrors.IsAlreadyExists(err) {
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool)).To(Succeed())
		} else {
			Expect(err).NotTo(HaveOccurred())
		}

		By("placing the Volume, as the volume scheduler would")
		place := storageac.Volume("web-0-root", ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName("vpool-a")))
		Expect(k8sClient.Status().Apply(ctx, place, client.FieldOwner("test-volume-scheduler"), client.ForceOwnership)).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.root"), va)).To(Succeed())
			g.Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, "vpool-a"))
			g.Expect(va.Spec.Epoch).To(Equal(int64(1)))
			g.Expect(va.Spec.StorageProviderRef).To(Equal(&runtimev1alpha1.StorageProviderReference{Name: "vpool-a", UID: pool.UID}))
		}).Should(Succeed())
	})

	It("names the storage provider of a grant whose pool is registered only later, woken by the registration", func() {
		poolName := "late-" + ns.Name
		place := storageac.Volume("web-0-root", ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(poolName)))
		Expect(k8sClient.Status().Apply(ctx, place, client.FieldOwner("test-volume-scheduler"), client.ForceOwnership)).To(Succeed())
		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.root"), va)).To(Succeed())
			g.Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, poolName))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.root"), va)).To(Succeed())
			g.Expect(va.Spec.StorageProviderRef).To(BeNil(), "the pool is not registered")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		pool := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: poolName}}
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, pool)
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web-0.e1.root"), va)).To(Succeed())
			g.Expect(va.Spec.StorageProviderRef).To(Equal(&runtimev1alpha1.StorageProviderReference{Name: poolName, UID: pool.UID}))
		}).Should(Succeed())
	})

	It("shows a binding conflict of a current-epoch network grant on the Machine, until it is gone", func() {
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.eth1"), na).Should(Succeed())
		provider := func(c *metav1ac.ConditionApplyConfiguration) {
			obj := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).
				WithStatus(runtimeac.NetworkAttachmentStatus().WithConditions(c.WithType(runtimev1alpha1.ConditionReady).WithLastTransitionTime(metav1.Now())))
			Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-network-provider"), client.ForceOwnership)).To(Succeed())
		}
		networkReady := func(g Gomega) *metav1.Condition {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			return meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionNetworkReady)
		}

		provider(metav1ac.Condition().WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonBindingConflict).WithMessage("committed on vtep-1"))
		Eventually(func(g Gomega) {
			c := networkReady(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBindingConflict))
			g.Expect(c.Message).To(Equal("interface eth1: committed on vtep-1"))
		}).Should(Succeed())

		provider(metav1ac.Condition().WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonReady).WithMessage("committed"))
		Eventually(func(g Gomega) { g.Expect(networkReady(g)).To(BeNil()) }).Should(Succeed())
	})

	It("shows a volume provider's refusal of the host on the Machine, until it is gone", func() {
		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web-0.e1.root"), va).Should(Succeed())
		provider := func(c *metav1ac.ConditionApplyConfiguration) {
			obj := runtimeac.VolumeAttachment(va.Name, va.Namespace).WithUID(va.UID).
				WithStatus(runtimeac.VolumeAttachmentStatus().WithConditions(c.WithType(runtimev1alpha1.ConditionAuthorized).WithLastTransitionTime(metav1.Now())))
			Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-volume-provider"), client.ForceOwnership)).To(Succeed())
		}
		authorized := func(g Gomega) *metav1.Condition {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(m.Status.Conditions, computev1alpha1.ConditionVolumesReady)).To(BeTrue(), "a refusal leaves VolumesReady alone")
			return meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionVolumesAuthorized)
		}

		provider(metav1ac.Condition().WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonPreviousBindingNotRevoked).WithMessage("host-1 still has it"))
		Eventually(func(g Gomega) {
			c := authorized(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPreviousBindingNotRevoked))
			g.Expect(c.Message).To(Equal("volume root: host-1 still has it"))
		}).Should(Succeed())

		provider(metav1ac.Condition().WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonAuthorized).WithMessage(""))
		Eventually(func(g Gomega) { g.Expect(authorized(g)).To(BeNil()) }).Should(Succeed())
	})
})
