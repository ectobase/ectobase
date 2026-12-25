// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance controller across epochs", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	ensureClass := func(name string, recovery *computev1alpha1.MachineClassRecovery) {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  recovery,
			},
		}
		if err := k8sClient.Create(ctx, class); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	}

	// newMachine creates the Machine web of class, with interface eth0 and
	// the volume data naming the Volume data.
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
		return m
	}

	// advance moves m to epoch as the lifecycle controller does.
	advance := func(m *computev1alpha1.Machine, epoch int64) {
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(epoch))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}

	epochOf := func(g Gomega, m *computev1alpha1.Machine) int64 {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		return got.Status.Epoch
	}

	BeforeEach(func() {
		ensureClass("small", nil)
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "epochs-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "data"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
	})

	It("initialises the epoch to 1 under its own field manager, and leaves it alone afterwards", func() {
		m := newMachine("small")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(slices.ContainsFunc(got.ManagedFields, func(f metav1.ManagedFieldsEntry) bool {
				return f.Manager == instance.EpochFieldManager && f.Subresource == "status"
			})).To(BeTrue(), "the epoch is initialised under %s", instance.EpochFieldManager)
		}).Should(Succeed())

		advance(m, 2)
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)), "the instance controller's status applies leave the epoch to its owner")
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("asks for the host that the Machine moved to if its guest starts again there without its memory", func() {
		m := newMachine("small")
		for _, end := range []struct {
			epoch        int64
			reason, want string
		}{{1, runtimev1alpha1.ReasonMemoryDropped, "host-1"}, {2, runtimev1alpha1.ReasonTerminated, ""}} {
			Eventually(func(g Gomega) {
				e := &runtimev1alpha1.MachineInstance{}
				g.Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d", end.epoch)), e)).To(Succeed())
				e.Status.Host = fmt.Sprintf("host-%d", end.epoch)
				meta.SetStatusCondition(&e.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: end.reason, Message: "x"})
				g.Expect(k8sClient.Status().Update(ctx, e)).To(Succeed())
			}).Should(Succeed())
			advance(m, end.epoch+1)
			next := &runtimev1alpha1.MachineInstance{}
			Eventually(k8sClient.Get).WithArguments(ctx, key(fmt.Sprintf("web.e%d", end.epoch+1)), next).Should(Succeed())
			if end.want == "" {
				Expect(next.Spec.TargetHostRef).To(BeNil())
			} else {
				Expect(next.Spec.TargetHostRef).To(HaveValue(HaveField("Name", end.want)))
			}
			Expect(next.Spec.HostRef).To(BeNil(), "it is only asked for")
		}
	})

	It("expands the next epoch with the previous cell, then prunes the earlier epoch whole", func() {
		m := newMachine("small")
		e1 := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), e1).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		e1Grant := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.data"), e1Grant).Should(Succeed())
		Expect(e1Grant.Spec.Epoch).To(Equal(int64(1)))

		By("placing epoch 1 on cell-a, as the scheduler does")
		place := runtimeac.MachineInstance(e1.Name, ns.Name).WithUID(e1.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName("cell-a").WithUID("cell-a-uid")))
		Expect(k8sClient.Apply(ctx, place, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).Should(Succeed())

		advance(m, 2)

		Eventually(func(g Gomega) {
			e2 := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), e2)).To(Succeed())
			g.Expect(e2.Spec.Epoch).To(Equal(int64(2)))
			g.Expect(e2.Spec.PreviousCellRef).NotTo(BeNil())
			g.Expect(*e2.Spec.PreviousCellRef).To(Equal(runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}))
			g.Expect(e2.Spec.CellRef).To(BeNil(), "the scheduler places the new epoch")
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e2.data"), va)).To(Succeed())
			g.Expect(va.Spec.Epoch).To(Equal(int64(2)), "the Volume's next epoch: the Machine's own earlier attachment does not hold the Volume")
		}).Should(Succeed())

		for name, obj := range map[string]client.Object{
			"web.e1":      &runtimev1alpha1.MachineInstance{},
			"web.e1.eth0": &runtimev1alpha1.NetworkAttachment{},
			"web.e1.data": &runtimev1alpha1.VolumeAttachment{},
		} {
			Eventually(k8sClient.Get).WithArguments(ctx, key(name), obj).Should(Satisfy(apierrors.IsNotFound), name)
		}

		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(2)))
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})
})

var _ = Describe("instance controller and a recovery", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// newMachine creates the Machine web of class small with the given
	// interfaces and volumes, each volume naming the Volume of its name.
	newMachine := func(class string, interfaces []string, volumes ...string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: class}},
		}
		for _, iface := range interfaces {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: iface, Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
		}
		for _, v := range volumes {
			m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{Name: v, VolumeRef: &computev1alpha1.LocalObjectReference{Name: v}})
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		return m
	}
	newVolume := func(name string) {
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
	}
	advance := func(m *computev1alpha1.Machine, epoch int64) {
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(epoch))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}
	// fence creates the Fence of epoch of the Machine web with uid, as the
	// lifecycle controller does.
	fence := func(uid types.UID, epoch int64) {
		Expect(k8sClient.Create(ctx, &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: fmt.Sprintf("web.e%d", epoch)},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: uid},
				Epoch:      epoch,
				Reason:     runtimev1alpha1.FenceReasonHostLost,
				Network:    &runtimev1alpha1.FenceNetwork{MachineUID: uid, UpToEpoch: epoch, Interfaces: []string{"eth0"}},
				Enforcers:  []string{"evpn"},
			},
		})).To(Succeed())
	}
	notFound := func(g Gomega, name string, obj client.Object) {
		err := k8sClient.Get(ctx, key(name), obj)
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s: %v", name, err)
	}

	BeforeEach(func() {
		ensureSmall := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "small"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		if err := k8sClient.Create(ctx, ensureSmall); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "recovery-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	It("expands the next epoch with the class of the epoch before, whatever became of the MachineClass", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "inherit-" + ns.Name},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Migration: &computev1alpha1.MachineClassMigration{Modes: []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}},
			},
		}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		m := newMachine(class.Name, []string{"eth0"})
		e1 := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), e1)).To(Succeed())
		Expect(e1.Spec.Class.Migration).To(HaveValue(HaveField("Modes", ConsistOf(runtimev1alpha1.MigrationModeOffline))))

		By("editing the class: the next epoch keeps what the lost one ran with")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.MachineClass{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(class), got)).To(Succeed())
			got.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("2")
			got.Spec.Migration = nil
			g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		advance(m, 2)
		e2 := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), e2).Should(Succeed())
		Expect(e2.Spec.Class).To(Equal(e1.Spec.Class))

		By("deleting the class: a recovery does not wait for it")
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(class), &computev1alpha1.MachineClass{}).
			Should(Satisfy(apierrors.IsNotFound))
		advance(m, 3)
		e3 := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e3"), e3).Should(Succeed())
		Expect(e3.Spec.Class).To(Equal(e1.Spec.Class))
	})

	It("grants nothing new at an epoch once it has read its Fence, and grants it at the next", func() {
		m := newMachine("small", []string{"eth0"}, "late")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeNotFound))
		}).Should(Succeed())

		fence(m.UID, 1)
		awaitFenced(ctx, m, 1)
		By("the volume becoming available, and an interface added, after the Fence was derived")
		newVolume("late")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Spec.Interfaces = append(got.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
			g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			notFound(g, "web.e1.late", &runtimev1alpha1.VolumeAttachment{})
			notFound(g, "web.e1.eth1", &runtimev1alpha1.NetworkAttachment{})
			vol := &storagev1alpha1.Volume{}
			g.Expect(k8sClient.Get(ctx, key("late"), vol)).To(Succeed())
			g.Expect(vol.Status.AttachmentEpoch).To(BeZero(), "no volume epoch is taken at a fenced epoch")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		advance(m, 2)
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.late"), &runtimev1alpha1.VolumeAttachment{}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth1"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
	})

	It("shows the current epoch's state and host after an advance, even when that epoch is fenced at once", func() {
		m := newMachine("small", []string{"eth0"})
		e1 := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), e1)).To(Succeed())
		reported := runtimeac.MachineInstance("web.e1", ns.Name).WithUID(e1.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning))
		Expect(k8sClient.Status().Apply(ctx, reported, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		status := func(g Gomega) computev1alpha1.MachineStatus {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			return got.Status
		}
		Eventually(func(g Gomega) {
			s := status(g)
			g.Expect(s.State).To(Equal(computev1alpha1.MachineStateRunning))
			g.Expect(s.Host).To(Equal("host-1"))
		}).Should(Succeed())
		volumesReady := meta.FindStatusCondition(status(Default).Conditions, computev1alpha1.ConditionVolumesReady)
		Expect(volumesReady).NotTo(BeNil())

		By("fencing epoch 2 before the instance controller ever sees the Machine at it")
		fence(m.UID, 2)
		advance(m, 2)
		Eventually(func(g Gomega) {
			s := status(g)
			g.Expect(s.Epoch).To(Equal(int64(2)))
			g.Expect(s.State).To(Equal(computev1alpha1.MachineStatePending), "epoch 2 has not reported: epoch 1's state is not its")
			g.Expect(s.Host).To(BeEmpty(), "epoch 2 runs on no host yet")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			notFound(g, "web.e2", &runtimev1alpha1.MachineInstance{})
			s := status(g)
			g.Expect(s.State).To(Equal(computev1alpha1.MachineStatePending))
			g.Expect(meta.FindStatusCondition(s.Conditions, computev1alpha1.ConditionVolumesReady)).To(Equal(volumesReady), "frozen at a fenced epoch")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("is not stopped by a Fence of an earlier incarnation of the Machine", func() {
		m := newMachine("small", []string{"eth0"}, "late")
		fence("earlier-incarnation", 1)
		newVolume("late")
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.late"), va)).To(Succeed())
			g.Expect(va.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMachineUID, string(m.UID)))
		}).Should(Succeed())
	})

	It("prunes only this Machine's earlier epochs", func() {
		m := newMachine("small", []string{"eth0"})
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		labelled := func(uid, machine string) map[string]string {
			return map[string]string{
				runtimev1alpha1.LabelMachineUID: uid,
				runtimev1alpha1.LabelMachine:    machine,
				runtimev1alpha1.LabelEpoch:      "1",
			}
		}
		strangers := map[string]client.Object{
			// an earlier incarnation of web left a grant under its name
			"web.e1.old": &runtimev1alpha1.NetworkAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.old", Labels: labelled("earlier-incarnation", "web")},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{
					ClassName: "evpn", InstanceName: "web.e1", Interface: "old", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
				},
			},
			// another Machine at its epoch 1
			"db.e1": &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "db.e1", Labels: labelled("db-uid", "db")},
				Spec: runtimev1alpha1.MachineInstanceSpec{
					MachineRef: runtimev1alpha1.MachineReference{Name: "db", UID: "db-uid"},
					Epoch:      1,
					Role:       runtimev1alpha1.RoleActive,
					Class:      runtimev1alpha1.InstanceClass{Name: "small"},
				},
			},
			"db.e1.eth0": &runtimev1alpha1.NetworkAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "db.e1.eth0", Labels: labelled("db-uid", "db")},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{
					ClassName: "evpn", InstanceName: "db.e1", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
				},
			},
		}
		// A grant names its instance's current UID, and is created after it.
		web := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), web)).To(Succeed())
		strangers["web.e1.old"].(*runtimev1alpha1.NetworkAttachment).Spec.InstanceUID = web.UID
		Expect(k8sClient.Create(ctx, strangers["db.e1"])).To(Succeed())
		strangers["db.e1.eth0"].(*runtimev1alpha1.NetworkAttachment).Spec.InstanceUID = strangers["db.e1"].GetUID()
		for name, obj := range strangers {
			if name == "db.e1" {
				continue
			}
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		}

		advance(m, 2)
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Consistently(func(g Gomega) {
			for name, obj := range strangers {
				got := obj.DeepCopyObject().(client.Object)
				g.Expect(k8sClient.Get(ctx, key(name), got)).To(Succeed(), name)
				g.Expect(got.GetDeletionTimestamp().IsZero()).To(BeTrue(), "%s is not this Machine's to prune", name)
			}
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})
})
