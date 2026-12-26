// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"strings"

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
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance controller", func() {
	ctx := context.Background()
	f := newFixture()

	// attached is web's grant of its volume at epoch 1.
	attached := func(g Gomega, machine, volume string) *runtimev1alpha1.VolumeAttachment {
		va := &runtimev1alpha1.VolumeAttachment{}
		g.Expect(k8sClient.Get(ctx, f.key(machine+".e1."+volume), va)).To(Succeed())
		return va
	}
	hasAttachment := func(machine, volume string) bool {
		return k8sClient.Get(ctx, f.key(machine+".e1."+volume), &runtimev1alpha1.VolumeAttachment{}) == nil
	}
	// volumesSay waits until m says reason about its volumes.
	volumesSay := func(m *computev1alpha1.Machine, reason, message string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			c := f.condition(g, m, computev1alpha1.ConditionVolumesReady)
			g.Expect(c.Reason).To(Equal(reason), c.Message)
			g.Expect(c.Message).To(ContainSubstring(message))
			g.Expect(c.Status == metav1.ConditionTrue).To(Equal(reason == computev1alpha1.ReasonVolumesReady))
		}).Should(Succeed())
	}

	It("expands a Machine into its assignment and base grants, each owned by the one above it", func() {
		m := f.started(func(m *computev1alpha1.Machine) {
			m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth1", f.plugin))
			m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{Name: "scratch", EmptyDisk: &computev1alpha1.EmptyDiskSource{}})
		})
		a := f.instanceAt(Default, 1)
		Expect(a.Spec.Epoch).To(Equal(int64(1)))
		Expect(a.Spec.Class.Name).To(Equal("small"))
		Expect(a.Spec.Class.Resources.Cpu().String()).To(Equal("1"))
		Expect(a.Spec.MachineRef.UID).To(Equal(m.UID))
		Expect(a.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMachineUID, string(m.UID)))
		Expect(metav1.IsControlledBy(a, m)).To(BeTrue())
		Expect(a.Spec.Volumes).To(HaveLen(2))
		var fields string
		for _, e := range a.ManagedFields {
			if e.Manager == instance.FieldManager && e.Operation == metav1.ManagedFieldsOperationApply && e.Subresource == "" {
				fields = e.FieldsV1.GetRawString()
			}
		}
		Expect(fields).To(ContainSubstring(`"f:spec"`), "applied under %s", instance.FieldManager)

		for _, name := range []string{"web.e1.eth0", "web.e1.eth1"} {
			na := &runtimev1alpha1.NetworkAttachment{}
			Expect(k8sClient.Get(ctx, f.key(name), na)).To(Succeed())
			Expect(na.Spec.ClassName).To(Equal(f.plugin))
			Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelProvider, f.plugin))
			Expect(metav1.IsControlledBy(na, a)).To(BeTrue())
		}
		vol, pool := &storagev1alpha1.Volume{}, &storagev1alpha1.VolumePool{}
		Expect(k8sClient.Get(ctx, f.key("web-root"), vol)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: f.pool}, pool)).To(Succeed())
		va := attached(Default, "web", "root")
		Expect(va.Spec.VolumeRef.Name).To(Equal("web-root"))
		Expect(metav1.IsControlledBy(va, a)).To(BeTrue())
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(vol.UID)))
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, f.pool))
		Expect(va.Spec.StorageProviderRef).To(Equal(&runtimev1alpha1.StorageProviderReference{Name: f.pool, UID: pool.UID}))
		Expect(hasAttachment("web", "scratch")).To(BeFalse(), "emptyDisk volumes get no grant")
		volumesSay(m, computev1alpha1.ReasonVolumesReady, "")

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		var owner string
		for _, e := range m.ManagedFields {
			if e.FieldsV1 != nil && e.Subresource == "status" && strings.Contains(e.FieldsV1.GetRawString(), `"f:epoch"`) {
				owner = e.Manager
			}
		}
		Expect(owner).To(Equal(instance.EpochFieldManager), "the first epoch has a field manager of its own")
	})

	It("leaves fields owned by other managers untouched, and follows the Machine's power", func() {
		m := f.started()
		Expect(f.instanceAt(Default, 1).Spec.Power).To(Equal(runtimev1alpha1.PowerOn), "the default")
		cell := f.newCell("cell")
		f.inCell(1, cell)
		f.update(m, func(m *computev1alpha1.Machine) {
			m.Spec.Power = computev1alpha1.PowerOff
			m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth1", f.plugin))
		})
		Eventually(func(g Gomega) {
			a := f.instanceAt(g, 1)
			g.Expect(a.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
			g.Expect(a.Spec.Interfaces).To(HaveLen(2))
			g.Expect(a.Spec.CellRef).To(Equal(cell))
		}).Should(Succeed())
	})

	It("waits for a missing MachineClass, and keeps what it resolved when that changes", func() {
		f.newVolume("web-root", f.pool)
		class := "late-" + f.ns.Name
		m := f.machine(func(m *computev1alpha1.Machine) { m.Spec.MachineClassRef.Name = class })
		Eventually(func(g Gomega) { g.Expect(f.status(g, m).Epoch).To(Equal(int64(1))) }).Should(Succeed())
		Consistently(k8sClient.Get).WithArguments(ctx, f.key("web.e1"), &runtimev1alpha1.MachineInstance{}).WithTimeout(holdsFor).
			Should(Satisfy(apierrors.IsNotFound))
		c := f.class(class, nil)
		f.activeAt(1)
		c.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("4")
		Expect(k8sClient.Update(ctx, c)).To(Succeed())
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		Eventually(func(g Gomega) { g.Expect(f.instanceAt(g, 1).Spec.Power).To(Equal(runtimev1alpha1.PowerOff)) }).Should(Succeed())
		Expect(f.instanceAt(Default, 1).Spec.Class.Resources.Cpu().String()).To(Equal("1"))
	})

	It("copies the class's migration modes into the assignment", func() {
		offline := []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}
		for name, tc := range map[string]struct {
			class *computev1alpha1.MachineClassMigration
			want  *runtimev1alpha1.InstanceClassMigration
		}{
			"offline-only": {&computev1alpha1.MachineClassMigration{Modes: offline}, &runtimev1alpha1.InstanceClassMigration{Modes: []runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeOffline}}},
			"never":        {&computev1alpha1.MachineClassMigration{}, &runtimev1alpha1.InstanceClassMigration{}},
			"plain":        {nil, nil},
		} {
			f.newVolume(name, f.pool)
			class := f.class(name+"-"+f.ns.Name, tc.class)
			DeferCleanup(k8sClient.Delete, ctx, class)
			f.machine(func(m *computev1alpha1.Machine) {
				m.Name, m.Spec.MachineClassRef.Name, m.Spec.Volumes = name, class.Name, []computev1alpha1.MachineVolume{ref("root", name)}
			})
			a := &runtimev1alpha1.MachineInstance{}
			Eventually(k8sClient.Get).WithArguments(ctx, f.key(name+".e1"), a).Should(Succeed())
			if tc.want == nil {
				Expect(a.Spec.Class.Migration).To(BeNil(), "no stanza: Live and Offline")
				continue
			}
			Expect(a.Spec.Class.Migration).NotTo(BeNil(), "a class that never migrates keeps its stanza")
			Expect(a.Spec.Class.Migration.Modes).To(ConsistOf(tc.want.Modes))
		}
	})

	It("does not adopt what an earlier incarnation left", func() {
		m := f.started()
		old := f.instanceAt(Default, 1)
		By("deleting the Machine; nobody ends its delegation here, so all of it stays")
		f.remove(m)
		f.newVolume("other", f.pool)
		again := f.machine(func(m *computev1alpha1.Machine) {
			m.Spec.Volumes = []computev1alpha1.MachineVolume{ref("root", "other")}
		})
		Consistently(func(g Gomega) {
			g.Expect(f.instanceAt(g, 1).UID).To(Equal(old.UID))
			g.Expect(f.status(g, again).Epoch).To(BeZero())
		}).WithTimeout(holdsFor).Should(Succeed())

		By("its assignment going, and its grants only later")
		f.remove(old)
		Eventually(func(g Gomega) { g.Expect(f.instanceAt(g, 1).Spec.MachineRef.UID).To(Equal(again.UID)) }).Should(Succeed())
		volumesSay(again, computev1alpha1.ReasonVolumeReleasing, "web.e1.root")
		Consistently(func() int64 { return f.counter("other") }).WithTimeout(holdsFor).Should(BeZero(), "no pass burns an epoch")
		f.remove(attached(Default, "web", "root"))
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, f.key("web.e1.eth0"), na)).To(Succeed())
		f.remove(na)
		f.activeAt(1)
		Expect(attached(Default, "web", "root").Spec.VolumeRef.Name).To(Equal("other"))
		Expect(f.counter("other")).To(Equal(1 + w))
	})

	It("projects the assignment's state and host onto the Machine", func() {
		m := f.started()
		shows := func(state computev1alpha1.MachineState, host string) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				s := f.status(g, m)
				g.Expect(s.State).To(Equal(state))
				g.Expect(s.Host).To(Equal(host))
				g.Expect(s.Epoch).To(Equal(int64(1)))
			}).Should(Succeed())
		}
		shows(computev1alpha1.MachineStatePending, "")
		f.reports(1, runtimeac.MachineInstanceStatus().WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning))
		shows(computev1alpha1.MachineStateRunning, "host-1")
		f.reports(1, runtimeac.MachineInstanceStatus().WithHost("").WithState(runtimev1alpha1.InstanceStateStopped))
		shows(computev1alpha1.MachineStateStopped, "")
	})

	It("lets only one Machine attach a Volume, and the other once the holder's attachment is gone", func() {
		f.newVolume("shared", f.pool)
		named := func(name string) *computev1alpha1.Machine {
			return f.machine(func(m *computev1alpha1.Machine) {
				m.Name, m.Spec.Volumes = name, []computev1alpha1.MachineVolume{ref("data", "shared")}
			})
		}
		a, b := named("a"), named("b")
		var winner, loser *computev1alpha1.Machine
		Eventually(func(g Gomega) {
			aHas, bHas := hasAttachment("a", "data"), hasAttachment("b", "data")
			g.Expect(aHas || bHas).To(BeTrue())
			g.Expect(aHas && bHas).To(BeFalse(), "two Machines attach one Volume")
			winner, loser = a, b
			if bHas {
				winner, loser = b, a
			}
		}).Should(Succeed())
		volumesSay(loser, computev1alpha1.ReasonVolumeInUse, "Machine "+winner.Name)
		Consistently(hasAttachment).WithArguments(loser.Name, "data").WithTimeout(holdsFor).Should(BeFalse())
		Expect(f.counter("shared")).To(Equal(1 + w))

		By("deleting the holder, whose attachment its backend still holds")
		f.d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
		grant := attached(Default, winner.Name, "data")
		f.remove(winner)
		Expect(k8sClient.Delete(ctx, grant)).To(Succeed())
		volumesSay(loser, computev1alpha1.ReasonVolumeInUse, "Machine "+winner.Name+" (releasing it)")
		Consistently(hasAttachment).WithArguments(loser.Name, "data").WithTimeout(holdsFor).Should(BeFalse())
		f.letGo(grant)
		Eventually(func(g Gomega) {
			g.Expect(attached(g, loser.Name, "data").Spec.Epoch).To(Equal(2+w), "the epoch after the range of the one before")
		}).Should(Succeed())
		volumesSay(loser, computev1alpha1.ReasonVolumesReady, "")
	})

	It("reports a Volume that is missing, keeps the rest going, and attaches it once it exists", func() {
		m := f.started()
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "late")) })
		volumesSay(m, computev1alpha1.ReasonVolumeNotFound, "Volume late does not exist")
		f.shows(m, computev1alpha1.ReasonDelegated, "")
		Expect(f.instanceAt(Default, 1).Spec.Volumes).To(HaveLen(1))
		f.newVolume("late", f.pool)
		Eventually(hasAttachment).WithArguments("web", "data").Should(BeTrue())
		volumesSay(m, computev1alpha1.ReasonVolumesReady, "")
	})

	DescribeTable("a volume whose attachment is on its way out leaves the assignment, and comes back with the next one, at a new range",
		func(leave func(*computev1alpha1.Machine), volume string, epoch int64) {
			f.newVolume("data", f.pool)
			f.newVolume("logs", f.pool)
			f.newVolume("other", f.pool)
			m := f.started(func(m *computev1alpha1.Machine) {
				m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data"), ref("logs", "logs"))
			})
			names := func(g Gomega) []string {
				var out []string
				for _, v := range f.instanceAt(g, 1).Spec.Volumes {
					out = append(out, v.Name)
				}
				return out
			}
			was := attached(Default, "web", "data")
			f.d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
			leave(m)
			Eventually(names).Should(Equal([]string{"root", "logs"}), "the others stay")
			volumesSay(m, computev1alpha1.ReasonVolumeReleasing, "")
			Consistently(func(g Gomega) {
				g.Expect(names(g)).To(Equal([]string{"root", "logs"}))
				g.Expect(attached(g, "web", "data").UID).To(Equal(was.UID))
			}).WithTimeout(holdsFor).Should(Succeed())
			f.d.Hold(nil)
			Eventually(names).Should(Equal([]string{"root", "data", "logs"}))
			va, vol := attached(Default, "web", "data"), &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, f.key(volume), vol)).To(Succeed())
			Expect(va.UID).NotTo(Equal(was.UID))
			Expect(va.DeletionTimestamp).To(BeNil())
			Expect(va.Spec.VolumeRef.Name).To(Equal(volume))
			Expect(va.Spec.Epoch).To(Equal(epoch))
			Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(vol.UID)))
			volumesSay(m, computev1alpha1.ReasonVolumesReady, "")
		},
		Entry("another Volume under its name", func(m *computev1alpha1.Machine) {
			f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes[1].VolumeRef.Name = "other" })
		}, "other", int64(1)),
		Entry("the Volume made again under its name", func(*computev1alpha1.Machine) {
			vol := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, f.key("data"), vol)).To(Succeed())
			f.remove(vol)
			f.newVolume("data", f.pool)
		}, "data", int64(1)),
		Entry("its attachment deleted by hand", func(*computev1alpha1.Machine) {
			Expect(k8sClient.Delete(ctx, attached(Default, "web", "data"))).To(Succeed())
		}, "data", 2+w),
	)

	It("shows a binding conflict of an interface on the Machine, until it is gone", func() {
		m := f.started(func(m *computev1alpha1.Machine) { m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth1", f.plugin)) })
		says := func(c *metav1ac.ConditionApplyConfiguration) {
			GinkgoHelper()
			Expect(k8sClient.Status().Apply(ctx, runtimeac.NetworkAttachment("web.e1.eth1", f.ns.Name).WithStatus(runtimeac.NetworkAttachmentStatus().
				WithConditions(c.WithType(runtimev1alpha1.ConditionReady).WithLastTransitionTime(metav1.Now()))),
				client.FieldOwner("test-network-provider"), client.ForceOwnership)).To(Succeed())
		}
		says(metav1ac.Condition().WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonBindingConflict).WithMessage("committed on vtep-1"))
		Eventually(func(g Gomega) {
			c := f.condition(g, m, computev1alpha1.ConditionNetworkReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBindingConflict))
			g.Expect(c.Message).To(Equal("interface eth1: committed on vtep-1"))
		}).Should(Succeed())
		says(metav1ac.Condition().WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonReady).WithMessage("committed"))
		Eventually(func(g Gomega) {
			g.Expect(meta.FindStatusCondition(f.status(g, m).Conditions, computev1alpha1.ConditionNetworkReady)).To(BeNil())
		}).Should(Succeed())
	})
})

var _ = Describe("instance controller across epochs", func() {
	ctx := context.Background()
	f := newFixture()

	It("makes the next assignment from the one before, whatever became of the class, and prunes that one whole", func() {
		class := f.class("inherited-"+f.ns.Name, &computev1alpha1.MachineClassMigration{Modes: []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}})
		m := f.started(func(m *computev1alpha1.Machine) { m.Spec.MachineClassRef.Name = class.Name })
		cell := f.newCell("cell")
		f.inCell(1, cell)
		f.reports(1, runtimeac.MachineInstanceStatus().WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning))
		Eventually(func(g Gomega) { g.Expect(f.status(g, m).Host).To(Equal("host-1")) }).Should(Succeed())
		first := f.instanceAt(Default, 1)
		Expect(first.Spec.Class.Migration.Modes).To(ConsistOf(runtimev1alpha1.MigrationModeOffline))
		class.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("2")
		class.Spec.Migration = nil
		Expect(k8sClient.Update(ctx, class)).To(Succeed())

		By("things that are not its: a grant of an earlier incarnation, and another Machine's")
		labels := func(uid, machine string) map[string]string {
			return map[string]string{runtimev1alpha1.LabelMachineUID: uid, runtimev1alpha1.LabelMachine: machine, runtimev1alpha1.LabelEpoch: "1"}
		}
		db := f.machine(func(m *computev1alpha1.Machine) {
			f.newVolume("db", f.pool)
			m.Name, m.Spec.Volumes = "db", []computev1alpha1.MachineVolume{ref("root", "db")}
		})
		Eventually(func(g Gomega) { g.Expect(f.status(g, db).Conditions).NotTo(BeEmpty()) }).Should(Succeed())
		f.shows(db, computev1alpha1.ReasonDelegated, "")
		stranger := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: f.ns.Name, Name: "gone.e1", Labels: labels("an-earlier-web", "web")},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "gone", UID: "an-earlier-web"}, Epoch: 1,
				Role: runtimev1alpha1.RoleReservation, Class: runtimev1alpha1.InstanceClass{Name: "small"}, Reservation: &runtimev1alpha1.InstanceReservation{}},
		}
		Expect(k8sClient.Create(ctx, stranger)).To(Succeed())

		f.advance(m, 2+w)
		second := f.activeAt(2 + w)
		Expect(second.Spec.Class).To(Equal(first.Spec.Class), "what the one before ran with")
		Expect(second.Spec.PreviousCellRef).To(Equal(cell))
		Expect(second.Spec.CellRef).To(BeNil(), "the scheduler gives it its cell")
		Expect(second.Spec.Delegation.UpToEpoch).To(Equal(2 + 2*w))
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, f.key("web.e1002.root"), va)).To(Succeed())
		Expect(va.Spec.Epoch).To(Equal(2+w), "above the range before: the Machine's own earlier attachment does not hold the Volume")
		Eventually(func(g Gomega) {
			s := f.status(g, m)
			g.Expect(s.State).To(Equal(computev1alpha1.MachineStatePending), "what the epoch before did is not its")
			g.Expect(s.Host).To(BeEmpty())
			g.Expect(s.Epoch).To(Equal(2 + w))
		}).Should(Succeed())
		f.goes(&runtimev1alpha1.NetworkAttachment{}, "web.e1.eth0")
		f.goes(&runtimev1alpha1.VolumeAttachment{}, "web.e1.root")
		f.goes(&runtimev1alpha1.MachineInstance{}, "web.e1")

		By("the class deleted: a recovery does not wait for it")
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		f.advance(m, 3+2*w)
		Expect(f.activeAt(3 + 2*w).Spec.Class).To(Equal(first.Spec.Class))
		f.goes(&runtimev1alpha1.MachineInstance{}, "web.e1002")
		f.stays(&runtimev1alpha1.MachineInstance{}, "gone.e1")
		f.stays(&runtimev1alpha1.MachineInstance{}, "db.e1")
		f.stays(&runtimev1alpha1.NetworkAttachment{}, "db.e1.eth0")
		f.stays(&runtimev1alpha1.VolumeAttachment{}, "db.e1.root")
	})
})
