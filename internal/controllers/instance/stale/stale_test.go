// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance controller under a stale cache", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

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

	// newMachine creates a Machine of class small whose volume "root" names
	// the given Volume, plus the given interfaces.
	newMachine := func(name, volume string, interfaces ...string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: volume}},
				},
			},
		}
		for _, iface := range interfaces {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: iface, Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}

	reconcile := func(r *instance.Reconciler, machine string) (ctrl.Result, error) {
		return r.Reconcile(ctx, ctrl.Request{NamespacedName: key(machine)})
	}
	// settle reconciles machine with a reader that is current.
	settle := func(machine string) {
		_, err := reconcile(&instance.Reconciler{Client: k8sClient, APIReader: k8sClient}, machine)
		Expect(err).NotTo(HaveOccurred())
	}

	getVolume := func(name string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
		return vol
	}
	getGrant := func(name string) (*runtimev1alpha1.VolumeAttachment, error) {
		va := &runtimev1alpha1.VolumeAttachment{}
		return va, k8sClient.Get(ctx, key(name), va)
	}
	setCounter := func(volume string, epoch int64) {
		counter := storageac.Volume(volume, ns.Name).WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(epoch))
		Expect(k8sClient.Status().Apply(ctx, counter, client.FieldOwner(instance.FieldManager), client.ForceOwnership)).To(Succeed())
	}
	volumesReady := func(machine string) *metav1.Condition {
		m := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, key(machine), m)).To(Succeed())
		c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionVolumesReady)
		Expect(c).NotTo(BeNil())
		return c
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
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-stale-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	It("keeps the epoch of an attachment the cache does not show yet", func() {
		newVolume("data")
		newMachine("web", "data")
		settle("web")
		va, err := getGrant("web.e1.root")
		Expect(err).NotTo(HaveOccurred())
		Expect(va.Spec.Epoch).To(Equal(int64(1)))

		reader := newStaleClient(k8sClient)
		reader.HideVolumeAttachments()
		_, err = reconcile(&instance.Reconciler{Client: reader, APIReader: k8sClient}, "web")
		Expect(err).NotTo(HaveOccurred())

		got, err := getGrant("web.e1.root")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.UID).To(Equal(va.UID))
		Expect(got.Spec.Epoch).To(Equal(int64(1)), "the attachment keeps its epoch")
		Expect(getVolume("data").Status.AttachmentEpoch).To(Equal(int64(1)), "no epoch was taken for it")
		Expect(volumesReady("web").Status).To(Equal(metav1.ConditionTrue))
	})

	It("does not re-create, under its old epoch, an attachment deleted while the cache still shows it", func() {
		newVolume("data")
		newMachine("web", "data")
		settle("web")
		va, err := getGrant("web.e1.root")
		Expect(err).NotTo(HaveOccurred())

		reader := newStaleClient(k8sClient)
		reader.Freeze(va)
		Expect(k8sClient.Delete(ctx, va)).To(Succeed())

		res, err := reconcile(&instance.Reconciler{Client: reader, APIReader: k8sClient}, "web")
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		_, err = getGrant("web.e1.root")
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)

		By("re-creating it under the next epoch once the cache catches up")
		settle("web")
		got, err := getGrant("web.e1.root")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.Spec.Epoch).To(Equal(int64(2)))
	})

	It("takes the next epoch from the Volume as the apiserver has it, not as the cache does", func() {
		vol := newVolume("data")
		reader := newStaleClient(k8sClient)
		reader.Freeze(vol)
		setCounter("data", 3)
		newMachine("web", "data")

		_, err := reconcile(&instance.Reconciler{Client: reader, APIReader: k8sClient}, "web")
		Expect(err).NotTo(HaveOccurred())
		va, err := getGrant("web.e1.root")
		Expect(err).NotTo(HaveOccurred())
		Expect(va.Spec.Epoch).To(Equal(int64(4)))
		Expect(getVolume("data").Status.AttachmentEpoch).To(Equal(int64(4)))
	})

	It("requeues, taking no epoch, when the Volume changed after it was read", func() {
		vol := newVolume("data")
		reader := newStaleClient(k8sClient)
		reader.Freeze(vol)
		setCounter("data", 3)
		newMachine("web", "data")

		res, err := reconcile(&instance.Reconciler{Client: k8sClient, APIReader: reader}, "web")
		Expect(err).NotTo(HaveOccurred(), "a conflict on the counter is a requeue, not an error")
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(getVolume("data").Status.AttachmentEpoch).To(Equal(int64(3)), "the counter is guarded by the resourceVersion read")
		_, err = getGrant("web.e1.root")
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
	})

	It("finds the holder of a Volume past a cache that does not show its attachment", func() {
		newVolume("data")
		newMachine("db", "data")
		settle("db")
		_, err := getGrant("db.e1.root")
		Expect(err).NotTo(HaveOccurred())

		newMachine("web", "data")
		reader := newStaleClient(k8sClient)
		reader.HideVolumeAttachments()
		_, err = reconcile(&instance.Reconciler{Client: reader, APIReader: k8sClient}, "web")
		Expect(err).NotTo(HaveOccurred())

		_, err = getGrant("web.e1.root")
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
		c := volumesReady("web")
		Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeInUse))
		Expect(c.Message).To(ContainSubstring("Machine db"))
		Expect(getVolume("data").Status.AttachmentEpoch).To(Equal(int64(1)))
	})

	It("treats a terminating Volume as missing", func() {
		vol := newVolume("data")
		vol.Finalizers = []string{"test.ectobase.dev/hold"}
		Expect(k8sClient.Update(ctx, vol)).To(Succeed())
		DeferCleanup(func() {
			vol := getVolume("data")
			vol.Finalizers = nil
			Expect(k8sClient.Update(ctx, vol)).To(Succeed())
		})
		Expect(k8sClient.Delete(ctx, vol)).To(Succeed())
		newMachine("web", "data")

		settle("web")
		_, err := getGrant("web.e1.root")
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
		Expect(volumesReady("web").Reason).To(Equal(computev1alpha1.ReasonVolumeNotFound))
		Expect(getVolume("data").Status.AttachmentEpoch).To(BeZero())
	})

	It("releases an attachment of another Volume before attaching the one the Machine now names", func() {
		newVolume("data")
		other := newVolume("other")
		// The boot volume, the first entry, may not change: root comes second.
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "boot", EmptyDisk: &computev1alpha1.EmptyDiskSource{}},
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		settle("web")

		Expect(k8sClient.Get(ctx, key("web"), m)).To(Succeed())
		m.Spec.Volumes[1].VolumeRef.Name = "other"
		Expect(k8sClient.Update(ctx, m)).To(Succeed())

		settle("web")
		Expect(volumesReady("web").Reason).To(Equal(computev1alpha1.ReasonVolumeReleasing))
		_, err := getGrant("web.e1.root")
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the attachment of the old Volume is pruned, got %v", err)

		settle("web")
		va, err := getGrant("web.e1.root")
		Expect(err).NotTo(HaveOccurred())
		Expect(va.Spec.VolumeRef.Name).To(Equal("other"))
		Expect(va.Spec.Epoch).To(Equal(int64(1)), "the first epoch of the other Volume")
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(other.UID)))
		Expect(getVolume("data").Status.AttachmentEpoch).To(Equal(int64(1)))
	})

	Describe("a volume whose attachment is on its way out", func() {
		const hold = "test.ectobase.dev/hold"
		names := func() []string {
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			var names []string
			for _, v := range inst.Spec.Volumes {
				names = append(names, v.Name)
			}
			return names
		}
		// report is what web's cell says of its instance at its current generation.
		report := func(state runtimev1alpha1.InstanceState) {
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			inst.Status.State = state
			meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady,
				Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady, ObservedGeneration: inst.Generation})
			Expect(k8sClient.Status().Update(ctx, inst)).To(Succeed())
		}
		change := func(mutate func(m *computev1alpha1.Machine)) {
			m := &computev1alpha1.Machine{}
			Expect(k8sClient.Get(ctx, key("web"), m)).To(Succeed())
			mutate(m)
			Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}
		remove := func(name string) {
			change(func(m *computev1alpha1.Machine) {
				m.Spec.Volumes = slices.DeleteFunc(m.Spec.Volumes, func(v computev1alpha1.MachineVolume) bool { return v.Name == name })
			})
		}
		swap := func() {
			change(func(m *computev1alpha1.Machine) { m.Spec.Volumes[1].VolumeRef.Name = "other" })
		}
		power := func(p computev1alpha1.Power) {
			change(func(m *computev1alpha1.Machine) { m.Spec.Power = p })
			settle("web")
		}
		deleteGrant := func(name string) {
			va, err := getGrant(name)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Delete(ctx, va)).To(Succeed())
		}
		free := func(name string) {
			va, err := getGrant(name)
			Expect(err).NotTo(HaveOccurred())
			va.Finalizers = nil
			Expect(k8sClient.Update(ctx, va)).To(Succeed())
		}

		BeforeEach(func() {
			for _, name := range []string{"os", "data", "logs", "other"} {
				newVolume(name)
			}
			newMachine("web", "os")
			change(func(m *computev1alpha1.Machine) {
				for _, name := range []string{"data", "logs"} {
					m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{Name: name, VolumeRef: &computev1alpha1.LocalObjectReference{Name: name}})
				}
			})
			settle("web")
			// The backend and the host hold the attachments.
			for _, name := range []string{"web.e1.root", "web.e1.data"} {
				va, err := getGrant(name)
				Expect(err).NotTo(HaveOccurred())
				va.Finalizers = []string{hold}
				Expect(k8sClient.Update(ctx, va)).To(Succeed())
				DeferCleanup(func() {
					if va, err := getGrant(name); err == nil {
						va.Finalizers = nil
						Expect(k8sClient.Update(ctx, va)).To(Succeed())
					}
				})
			}
		})

		DescribeTable("leaves a guest that runs, and comes back with the next attachment",
			func(leave func(), volume string) {
				report(runtimev1alpha1.InstanceStateRunning)
				leave()
				settle("web")
				Expect(names()).To(Equal([]string{"root", "logs"}), "the guest keeps its other disks")

				By("staying away until the attachment is gone, whatever the cell has seen")
				settle("web")
				Expect(names()).To(Equal([]string{"root", "logs"}))
				report(runtimev1alpha1.InstanceStateRunning)
				settle("web")
				Expect(names()).To(Equal([]string{"root", "logs"}))
				Expect(volumesReady("web").Reason).To(Equal(computev1alpha1.ReasonVolumeReleasing))

				free("web.e1.data")
				settle("web")
				Expect(names()).To(Equal([]string{"root", "data", "logs"}))
				va, err := getGrant("web.e1.data")
				Expect(err).NotTo(HaveOccurred())
				Expect(va.Spec.VolumeRef.Name).To(Equal(volume))
				Expect(va.DeletionTimestamp).To(BeNil())
			},
			Entry("another Volume under its name", swap, "other"),
			Entry("removed and added again", func() {
				remove("data")
				settle("web")
				change(func(m *computev1alpha1.Machine) {
					m.Spec.Volumes = slices.Insert(m.Spec.Volumes, 1, computev1alpha1.MachineVolume{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"}})
				})
			}, "data"),
			Entry("its attachment deleted by hand", func() { deleteGrant("web.e1.data") }, "data"),
		)

		DescribeTable("stays with an instance whose guest is yet to start, or to stop",
			func(arrange func()) {
				arrange()
				settle("web")
				Expect(names()).To(Equal([]string{"root", "data", "logs"}))
			},
			Entry("no state is reported", swap),
			Entry("the machine is only being started", func() { report(runtimev1alpha1.InstanceStatePending); swap() }),
			Entry("the machine is stopped", func() { report(runtimev1alpha1.InstanceStateStopped); swap() }),
			Entry("the machine died", func() { report(runtimev1alpha1.InstanceStateTerminated); swap() }),
			Entry("the Machine is to be off", func() {
				report(runtimev1alpha1.InstanceStateRunning)
				power(computev1alpha1.PowerOff)
				report(runtimev1alpha1.InstanceStateRunning)
				swap()
			}),
			Entry("the state reported is that of the power-on before", func() {
				report(runtimev1alpha1.InstanceStateRunning)
				power(computev1alpha1.PowerOff)
				power(computev1alpha1.PowerOn)
				swap()
			}),
			Entry("it left the guest before the Machine was powered off", func() {
				report(runtimev1alpha1.InstanceStateRunning)
				swap()
				settle("web")
				Expect(names()).To(Equal([]string{"root", "logs"}))
				power(computev1alpha1.PowerOff)
				Expect(names()).To(Equal([]string{"root", "data", "logs"}))
				power(computev1alpha1.PowerOn)
			}),
			Entry("it is the boot volume", func() {
				report(runtimev1alpha1.InstanceStateRunning)
				deleteGrant("web.e1.root")
			}),
		)
	})

	It("takes no epoch while a network grant of an earlier incarnation holds its name", func() {
		newVolume("data")
		newMachine("web", "data", "eth0")
		foreign := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: "earlier-incarnation",
				runtimev1alpha1.LabelMachine:    "web",
			}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: "web.e1", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		// The earlier incarnation's instance, gone once its grant exists: a
		// grant is created only for an existing instance, naming its UID.
		earlier := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "earlier-incarnation"},
				Epoch: 1, Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, earlier)).To(Succeed())
		foreign.Spec.InstanceUID = earlier.UID
		Expect(k8sClient.Create(ctx, foreign)).To(Succeed())
		Expect(k8sClient.Delete(ctx, earlier)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(earlier), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))

		r := &instance.Reconciler{Client: k8sClient, APIReader: k8sClient}
		for range 3 {
			res, err := reconcile(r, "web")
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		}
		Expect(getVolume("data").Status.AttachmentEpoch).To(BeZero(), "no pass burns an epoch")

		By("attaching under the first epoch once the grant is gone")
		Expect(k8sClient.Delete(ctx, foreign)).To(Succeed())
		settle("web")
		va, err := getGrant("web.e1.root")
		Expect(err).NotTo(HaveOccurred())
		Expect(va.Spec.Epoch).To(Equal(int64(1)))
	})

	It("waits, without an error, while the grants name an earlier instance of the same Machine", func() {
		newVolume("data")
		newMachine("web", "data", "eth0")
		settle("web")
		old := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), old)).To(Succeed())

		By("forcing the instance away while its grants stay: without its finalizer, as an operator can")
		Expect(k8sClient.Delete(ctx, old)).To(Succeed())
		Expect(k8sClient.Get(ctx, key("web.e1"), old)).To(Succeed())
		Expect(old.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerGrants), "it stays until its grants are gone")
		forced := client.MergeFrom(old.DeepCopy())
		old.Finalizers = nil
		Expect(k8sClient.Patch(ctx, old, forced)).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		r := &instance.Reconciler{Client: k8sClient, APIReader: k8sClient}
		for range 2 {
			res, err := reconcile(r, "web")
			Expect(err).NotTo(HaveOccurred(), "a grant's instanceUID is immutable: applying the new UID would be refused")
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		}
		recreated := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), recreated)).To(Succeed())
		Expect(recreated.UID).NotTo(Equal(old.UID))

		By("applying the grants of the new instance once the old ones are gone")
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0"}})).To(Succeed())
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.root"}})).To(Succeed())
		settle("web")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		Expect(na.Spec.InstanceUID).To(Equal(recreated.UID))
	})

	It("keeps a live target that a Machine read from before its attempt does not show", func() {
		newVolume("data")
		m := newMachine("web", "data", "eth0")
		settle("web")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		before := m.DeepCopy()

		By("starting a live attempt to epoch 2 from a source of group g1, and expanding its target, which gets a place and then its grants")
		src := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
		report := runtimeac.MachineInstance(src.Name, ns.Name).WithUID(src.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning).
			WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration).WithHostMigrationGroup("g1"))
		Expect(k8sClient.Status().Apply(ctx, report, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		attempt := computeac.Machine("web", ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithMigration(
			computeac.MachineMigrationStatus().WithTargetEpoch(2).WithLastAttemptEpoch(2).WithSourceEpoch(1).
				WithPhase(computev1alpha1.MigrationPhaseMigrating).WithMode(computev1alpha1.MigrationModeLive).
				WithTrigger(computev1alpha1.MigrationTriggerManual)))
		Expect(k8sClient.Status().Apply(ctx, attempt, client.FieldOwner(lifecycle.MigrationFieldManager), client.ForceOwnership)).To(Succeed())
		settle("web")
		target := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e2"), target)).To(Succeed())
		Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleMigrationTarget))
		Expect(target.Spec.Reservation).NotTo(BeNil(), "it only holds a place")
		placed := runtimeac.MachineInstance(target.Name, ns.Name).WithUID(target.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithHost("host-2").WithHostRef(runtimeac.HostReference().WithName("host-2").WithUID("uid-2").WithGeneration("x")))
		Expect(k8sClient.Status().Apply(ctx, placed, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		settle("web")

		By("a pass that reads the Machine as it was before the attempt")
		reader := newStaleClient(k8sClient)
		reader.Freeze(before)
		_, err := reconcile(&instance.Reconciler{Client: reader, APIReader: k8sClient}, "web")
		Expect(err).NotTo(HaveOccurred())

		got := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e2"), got)).To(Succeed())
		Expect(got.UID).To(Equal(target.UID))
		Expect(got.DeletionTimestamp).To(BeNil(), "an epoch above no attempt the read shows is not the read's to prune")
		for _, name := range []string{"web.e2.root"} {
			va, err := getGrant(name)
			Expect(err).NotTo(HaveOccurred())
			Expect(va.DeletionTimestamp).To(BeNil(), name)
		}
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
		Expect(na.DeletionTimestamp).To(BeNil())
	})
})

// A pass that read the Machine live, before its epoch was released, may be about
// to create a grant of that epoch while the release and the advance go on.
var _ = Describe("instance controller about to grant at an epoch that ends", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	var m *computev1alpha1.Machine
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	request := func() ctrl.Request { return ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m)} }

	// status is the lifecycle controller's part: the epoch, and its release.
	status := func(epoch int64, released bool) {
		GinkgoHelper()
		s := computeac.MachineStatus().WithEpoch(epoch)
		if released {
			s.WithRelease(computeac.MachineRelease().WithEpoch(epoch).WithReason(computev1alpha1.ReleaseReasonTerminated).WithSince(metav1.Now().Rfc3339Copy()))
		}
		Expect(k8sClient.Status().Apply(ctx, computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(s),
			client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}
	settle := func() {
		GinkgoHelper()
		_, err := (&instance.Reconciler{Client: k8sClient, APIReader: k8sClient}).Reconcile(ctx, request())
		Expect(err).NotTo(HaveOccurred())
	}
	// grants are the UIDs of the Machine's grants that are not being deleted, by name.
	grants := func() map[string]types.UID {
		GinkgoHelper()
		uids := map[string]types.UID{}
		nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
		Expect(k8sClient.List(ctx, nets, client.InNamespace(ns.Name))).To(Succeed())
		Expect(k8sClient.List(ctx, vols, client.InNamespace(ns.Name))).To(Succeed())
		for _, na := range nets.Items {
			if na.DeletionTimestamp.IsZero() {
				uids[na.Name] = na.UID
			}
		}
		for _, va := range vols.Items {
			if va.DeletionTimestamp.IsZero() {
				uids[va.Name] = va.UID
			}
		}
		return uids
	}
	// nameOf is the object an apply configuration names.
	nameOf := func(obj runtime.ApplyConfiguration) string {
		switch o := obj.(type) {
		case *runtimeac.NetworkAttachmentApplyConfiguration:
			return *o.Name
		case *runtimeac.VolumeAttachmentApplyConfiguration:
			return *o.Name
		}
		return ""
	}
	// pass runs one pass from the Machine as it is now, and calls before ahead of
	// its create of the grant late.
	pass := func(late string, before func()) error {
		current := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), current)).To(Succeed())
		reader := newStaleClient(k8sClient)
		reader.Freeze(current)
		reached := false
		c := interceptor.NewClient(watchless{reader}, interceptor.Funcs{
			Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if nameOf(obj) == late && !reached {
					reached = true
					before()
				}
				return c.Apply(ctx, obj, opts...)
			},
		})
		_, err := (&instance.Reconciler{Client: c, APIReader: k8sClient}).Reconcile(ctx, request())
		Expect(reached).To(BeTrue(), "the pass applied no %s", late)
		return err
	}
	// kept copies the grant name, to be created again by hand.
	kept := func(name string) client.Object {
		GinkgoHelper()
		var obj client.Object = &runtimev1alpha1.NetworkAttachment{}
		if strings.HasSuffix(name, ".root") {
			obj = &runtimev1alpha1.VolumeAttachment{}
		}
		Expect(k8sClient.Get(ctx, key(name), obj)).To(Succeed())
		obj.SetUID("")
		obj.SetResourceVersion("")
		obj.SetManagedFields(nil)
		return obj
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-late-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "small"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}))).To(Succeed())
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "data"},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}})).To(Succeed())
		m = &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
			Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"}}},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
	})

	DescribeTable("gets its create refused once the epoch's instance is being deleted, and changes nothing of the next epoch",
		func(late string) {
			var next map[string]types.UID
			err := pass(late, func() {
				status(1, true)
				settle()
				Expect(grants()).To(BeEmpty())
				status(2, false)
				settle()
				next = grants()
			})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "expected Forbidden, got %v", err)
			settle()
			Expect(next).To(And(HaveLen(2), HaveKey("web.e2.eth0"), HaveKey("web.e2.root")))
			Expect(grants()).To(Equal(next))
		},
		Entry("a network grant", "web.e1.eth0"),
		Entry("a volume grant", "web.e1.root"),
	)

	// The apiserver checked the instance before its deletion, and wrote the grant
	// after it.
	DescribeTable("has the grant deleted that still got in, and nothing of the next epoch",
		func(late string) {
			settle()
			again := kept(late)
			status(1, true)
			// The next epoch is there while web.e1 is not yet being deleted: only so
			// does the late grant get past the admission.
			for name := range grants() {
				Expect(k8sClient.Delete(ctx, kept(name))).To(Succeed())
			}
			status(2, false)
			c := interceptor.NewClient(watchless{k8sClient}, interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if obj.GetName() == "web.e1" && again.GetUID() == "" {
						Expect(grants()).To(HaveKey("web.e2.root"))
						Expect(k8sClient.Create(ctx, again)).To(Succeed())
					}
					return c.Delete(ctx, obj, opts...)
				},
			})
			_, err := (&instance.Reconciler{Client: c, APIReader: k8sClient}).Reconcile(ctx, request())
			Expect(err).NotTo(HaveOccurred())
			next := grants()
			Expect(next).To(And(HaveLen(3), HaveKeyWithValue(late, again.GetUID())))

			settle()
			delete(next, late)
			Expect(grants()).To(Equal(next))
		},
		Entry("a network grant", "web.e1.eth0"),
		Entry("a volume grant", "web.e1.root"),
	)

	// heldAfter runs a pass that is held right after its first read of an object
	// like kind past the cache, while during goes on.
	heldAfter := func(kind client.Object, during func()) error {
		GinkgoHelper()
		held := false
		reader := interceptor.NewClient(watchless{k8sClient}, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				err := c.Get(ctx, key, obj, opts...)
				if reflect.TypeOf(obj) == reflect.TypeOf(kind) && !held {
					held = true
					during()
				}
				return err
			},
		})
		_, err := (&instance.Reconciler{Client: k8sClient, APIReader: reader}).Reconcile(ctx, request())
		Expect(held).To(BeTrue(), "the pass read no %T", kind)
		return err
	}

	It("still makes the grants of a pass that read no Fence before there was one, and they go with the epoch", func() {
		var f *runtimev1alpha1.Fence
		Expect(heldAfter(&runtimev1alpha1.Fence{}, func() {
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			f = lifecycle.FenceFor(m, 1, runtimev1alpha1.FenceReasonManual, lifecycle.HostCut{}, nil, nil)
			Expect(k8sClient.Create(ctx, f)).To(Succeed())
		})).To(Succeed())
		late := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.root"), late)).To(Succeed())
		Expect(late.Spec.Epoch).To(Equal(int64(1)))
		Expect(lifecycle.Covers(f, late)).To(BeFalse())
		Expect(grants()).To(And(HaveLen(2), HaveKey("web.e1.eth0")))

		By("a second pass, which reads the Fence")
		settle()
		Expect(grants()).To(HaveLen(2))

		By("the next epoch: its volume epoch is the higher one, and what came late goes")
		status(2, false)
		settle()
		Expect(grants()).To(And(HaveLen(2), HaveKey("web.e2.eth0"), HaveKey("web.e2.root")))
		next := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e2.root"), next)).To(Succeed())
		Expect(next.Spec.Epoch).To(Equal(int64(2)))
	})

	It("takes no volume epoch for a Machine epoch that is over, however late its pass goes on", func() {
		settle()
		// The pass has a grant to make: one with nothing to write reads no Machine.
		Expect(k8sClient.Delete(ctx, kept("web.e1.root"))).To(Succeed())
		Expect(heldAfter(&computev1alpha1.Machine{}, func() {
			// What a new leader and the lifecycle controller do meanwhile.
			status(1, true)
			settle()
			status(2, false)
			settle()
			settle()
			Expect(grants()).To(And(HaveLen(2), HaveKey("web.e2.eth0"), HaveKey("web.e2.root")))
		})).To(Succeed())
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key("data"), vol)).To(Succeed())
		Expect(vol.Status.AttachmentEpoch).To(Equal(int64(2)), "epoch 2 of the Machine has the highest epoch of its volume")
		Expect(grants()).NotTo(HaveKey("web.e1.root"))
		settle()
		Expect(grants()).To(And(HaveLen(2), HaveKey("web.e2.eth0"), HaveKey("web.e2.root")))
	})
})

// watchless is a client.Client where a client.WithWatch is asked for.
type watchless struct{ client.Client }

func (watchless) Watch(context.Context, client.ObjectList, ...client.ListOption) (watch.Interface, error) {
	return nil, errors.New("no watch in this suite")
}

var _ = Describe("instance controller initialising the epoch from a stale read", func() {
	ctx := context.Background()

	It("requeues, and leaves the epoch to its owner, when the Machine moved on since it was read", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "small"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		if err := k8sClient.Create(ctx, class); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-stale-epoch-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		By("freezing the Machine at epoch 0 while the lifecycle controller moved it to 2")
		reader := newStaleClient(k8sClient)
		reader.Freeze(m)
		moved := computeac.Machine("web", ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(2))
		Expect(k8sClient.Status().Apply(ctx, moved, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())

		res, err := (&instance.Reconciler{Client: reader, APIReader: k8sClient}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m)})
		Expect(err).NotTo(HaveOccurred(), "a conflict on the initialisation is a requeue, not an error")
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))

		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(Equal(int64(2)))
		var owners []string
		for _, f := range got.ManagedFields {
			if f.FieldsV1 != nil && strings.Contains(f.FieldsV1.GetRawString(), `"f:epoch"`) {
				owners = append(owners, f.Manager)
			}
		}
		Expect(owners).To(Equal([]string{lifecycle.FieldManager}), "the epoch's only owner is the lifecycle controller")
	})
})
