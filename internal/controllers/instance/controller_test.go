// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
		})
		a := f.instanceAt(Default, 1)
		Expect(a.Spec.Epoch).To(Equal(int64(1)))
		Expect(a.Spec.Class.Name).To(Equal("small"))
		Expect(a.Spec.Class.Resources.Cpu().String()).To(Equal("1"))
		Expect(a.Spec.MachineRef.UID).To(Equal(m.UID))
		Expect(a.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMachineUID, string(m.UID)))
		Expect(metav1.IsControlledBy(a, m)).To(BeTrue())
		Expect(a.Spec.Volumes).To(HaveLen(1))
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

	It("starts a Machine that is created with a forged status at its first epoch", func() {
		m := f.started(func(m *computev1alpha1.Machine) {
			m.Status = computev1alpha1.MachineStatus{Epoch: 7, DelegatedUpToEpoch: 1 << 40, ExecutionEpoch: 9, Host: "h", State: computev1alpha1.MachineStateRunning,
				Migration: &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 8}}
		})
		Eventually(func(g Gomega) {
			g.Expect(f.instanceAt(g, 1).Spec.Delegation).To(Equal(testenv.DelegatedRange(1)))
			g.Expect(f.status(g, m).Epoch).To(Equal(int64(1)))
		}).Should(Succeed())
		got := f.status(Default, m)
		Expect(got.DelegatedUpToEpoch).To(Equal(testenv.DelegatedRange(1).UpToEpoch))
		Expect(got.ExecutionEpoch).To(BeZero())
		Expect(got.Host).To(BeEmpty())
		Expect(got.Migration).To(BeNil())
		l := &runtimev1alpha1.MachineInstanceList{}
		Expect(k8sClient.List(ctx, l, client.InNamespace(f.ns.Name))).To(Succeed())
		Expect(l.Items).To(HaveLen(1))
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

	It("grants a disk to another Machine while the first write is waiting", func() {
		f.newVolume("web-root", f.pool)
		f.newVolume("db-root", f.pool)
		resume := writes.pause(f.key("web.e1.root"))
		DeferCleanup(resume)
		f.machine()
		Eventually(writes.attempts).ShouldNot(BeZero())

		f.machine(func(m *computev1alpha1.Machine) {
			m.Name = "db"
			m.Spec.Volumes = []computev1alpha1.MachineVolume{ref("root", "db-root")}
		})
		Eventually(hasAttachment).WithArguments("db", "root").Should(BeTrue())
		Expect(hasAttachment("web", "root")).To(BeFalse())
		resume()
		Eventually(hasAttachment).WithArguments("web", "root").Should(BeTrue())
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
		Expect(f.holder("shared")).To(Equal(winner.Name))

		By("switching the holder off")
		f.update(winner, func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		Consistently(f.holder).WithArguments("shared").WithTimeout(holdsFor).Should(Equal(winner.Name))

		By("deleting the holder, whose attachment its backend still holds")
		f.d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
		grant := attached(Default, winner.Name, "data")
		f.remove(winner)
		Expect(k8sClient.Delete(ctx, grant)).To(Succeed())
		volumesSay(loser, computev1alpha1.ReasonVolumeInUse, "Machine "+winner.Name+" (releasing it)")
		Consistently(hasAttachment).WithArguments(loser.Name, "data").WithTimeout(holdsFor).Should(BeFalse())
		f.letGo(grant)

		By("ending its delegation, whose record could still get the Volume until then")
		Consistently(f.holder).WithArguments("shared").WithTimeout(holdsFor).Should(Equal(winner.Name))
		a1 := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, f.key(winner.Name+".e1"), a1)).To(Succeed())
		f.remove(a1)
		Eventually(func(g Gomega) {
			g.Expect(attached(g, loser.Name, "data").Spec.Epoch).To(Equal(2+w), "the epoch after the range of the one before")
		}).Should(Succeed())
		volumesSay(loser, computev1alpha1.ReasonVolumesReady, "")
	})

	Describe("a Machine that has a range of a Volume on record, but no attachment as the write failed, while another one took the Volume", func() {
		var a, b *computev1alpha1.Machine
		BeforeEach(func() {
			f.newVolume("shared", f.pool)
			named := func(name string) *computev1alpha1.Machine {
				return f.machine(func(m *computev1alpha1.Machine) {
					m.Name, m.Spec.Volumes = name, []computev1alpha1.MachineVolume{ref("data", "shared")}
				})
			}
			writes.refuse(f.key("a.e1.data"))
			DeferCleanup(writes.reset)
			a = named("a")
			Eventually(writes.attempts).ShouldNot(BeZero())
			b = named("b")
			volumesSay(b, computev1alpha1.ReasonVolumeInUse, "Machine a")
			Expect(hasAttachment("b", "data")).To(BeFalse())
		})

		It("keeps the Volume, and attaches it with the epochs that it has", func() {
			writes.reset()
			volumesSay(a, computev1alpha1.ReasonVolumesReady, "")
			Expect(attached(Default, "a", "data").Spec.Epoch).To(Equal(int64(1)))
			Expect(f.holder("shared")).To(Equal("a"))
			Expect(hasAttachment("b", "data")).To(BeFalse())
			Expect(f.counter("shared")).To(Equal(1+w), "no pass burns an epoch")
		})
	})

	// What a late write of a deposed controller leaves, or somebody who writes the holder by hand.
	Describe("a Machine that has a range of a Volume on record, but no attachment, while another one is the holder", func() {
		var a, b *computev1alpha1.Machine
		BeforeEach(func() {
			f.newVolume("shared", f.pool)
			named := func(name string) *computev1alpha1.Machine {
				return f.machine(func(m *computev1alpha1.Machine) {
					m.Name, m.Spec.Volumes = name, []computev1alpha1.MachineVolume{ref("data", "shared")}
				})
			}
			writes.refuse(f.key("a.e1.data"))
			DeferCleanup(writes.reset)
			a = named("a")
			Eventually(writes.attempts).ShouldNot(BeZero())
			b = named("b")
			volumesSay(b, computev1alpha1.ReasonVolumeInUse, "Machine a")
			f.setHolder("shared", nil) // a has to give its range back first, so b gets the Volume
			Eventually(f.holder).WithArguments("shared").Should(Equal("b"))
			volumesSay(b, computev1alpha1.ReasonVolumesReady, "")
		})

		It("leaves it to that one", func() {
			writes.reset()
			volumesSay(a, computev1alpha1.ReasonVolumeInUse, "Machine b")
			Consistently(hasAttachment).WithArguments("a", "data").WithTimeout(holdsFor).Should(BeFalse())
			Expect(attached(Default, "b", "data").DeletionTimestamp).To(BeNil())
			was := f.counter("shared")
			Consistently(f.counter).WithArguments("shared").WithTimeout(holdsFor).Should(Equal(was), "no pass burns an epoch")
		})

		It("starts at a new range once that one is gone", func() {
			grant, assignment := attached(Default, "b", "data"), &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, f.key("b.e1"), assignment)).To(Succeed())
			f.remove(b)
			f.remove(grant)
			f.remove(assignment)
			writes.reset()
			Eventually(func(g Gomega) {
				va := attached(g, "a", "data")
				g.Expect(va.Spec.Epoch).To(BeNumerically(">", grant.Spec.Epoch+w))
				g.Expect(va.DeletionTimestamp).To(BeNil())
			}).Should(Succeed())
			Expect(f.holder("shared")).To(Equal("a"))
			volumesSay(a, computev1alpha1.ReasonVolumesReady, "")
			f.shows(a, computev1alpha1.ReasonDelegated, "")
		})
	})

	It("gives a range back whose attachment the backend has not accepted, once another Machine is the holder", func() {
		f.newVolume("shared", f.pool)
		f.holdStep(testenv.StepDelegate, "a.e1.data")
		a := f.machine(func(m *computev1alpha1.Machine) {
			m.Name, m.Spec.Volumes = "a", []computev1alpha1.MachineVolume{ref("data", "shared")}
		})
		Eventually(hasAttachment).WithArguments("a", "data").Should(BeTrue())
		b := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: f.ns.Name, Name: "b"}, Spec: *a.Spec.DeepCopy()}
		b.Spec.Power = computev1alpha1.PowerOff
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
		volumesSay(b, computev1alpha1.ReasonVolumeInUse, "held by Machine a")
		was := attached(Default, "a", "data").UID
		Eventually(func(g Gomega) {
			if f.holder("shared") == "a" {
				f.setHolder("shared", nil)
			}
			g.Expect(hasAttachment("b", "data")).To(BeTrue())
		}).Should(Succeed())
		volumesSay(a, computev1alpha1.ReasonVolumeInUse, "held by Machine b")
		Eventually(func() error { return k8sClient.Get(ctx, f.key("a.e1.data"), &runtimev1alpha1.VolumeAttachment{}) }).Should(Satisfy(apierrors.IsNotFound))
		Expect(attached(Default, "b", "data").UID).NotTo(Equal(was))
	})

	It("makes a Machine the holder again whose attachment stands", func() {
		f.started()
		was := attached(Default, "web", "root")
		f.setHolder("web-root", nil)
		Eventually(f.holder).WithArguments("web-root").Should(Equal("web"))
		is := attached(Default, "web", "root")
		Expect(is.UID).To(Equal(was.UID))
		Expect(is.DeletionTimestamp).To(BeNil())
		Expect(is.Spec.Epoch).To(Equal(was.Spec.Epoch))
	})

	It("clears the holder once a disk is off a Machine that runs, and another Machine gets it then", func() {
		f.newVolume("data", f.pool)
		m := f.started(func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data")) })
		b := f.machine(func(m *computev1alpha1.Machine) {
			m.Name, m.Spec.Volumes = "b", []computev1alpha1.MachineVolume{ref("data", "data")}
		})
		volumesSay(b, computev1alpha1.ReasonVolumeInUse, "Volume data is held by Machine web")
		f.d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes = m.Spec.Volumes[:1] })
		volumesSay(b, computev1alpha1.ReasonVolumeInUse, "held by Machine web (releasing it)")
		Consistently(f.holder).WithArguments("data").WithTimeout(holdsFor).Should(Equal("web"))
		f.d.Hold(nil)
		volumesSay(b, computev1alpha1.ReasonVolumesReady, "")
		Expect(f.holder("data")).To(Equal("b"))
		Expect(f.holder("web-root")).To(Equal("web"))
	})

	It("gives a Volume that is being deleted to its holder at each epoch, and to nobody once that let it go", func() {
		vol := f.newVolume("data", f.pool)
		Expect(k8sClient.Get(ctx, f.key("data"), vol)).To(Succeed())
		vol.Finalizers = append(vol.Finalizers, "test.ectobase.dev/provider") // as its provider has
		Expect(k8sClient.Update(ctx, vol)).To(Succeed())
		DeferCleanup(func() { f.letGo(vol) })
		m := f.started(func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data")) })
		Expect(k8sClient.Delete(ctx, vol)).To(Succeed())
		b := f.machine(func(m *computev1alpha1.Machine) {
			m.Name, m.Spec.Volumes = "b", []computev1alpha1.MachineVolume{ref("data", "data")}
		})
		volumesSay(b, computev1alpha1.ReasonVolumeNotFound, "Volume data is being deleted")

		By("the holder's next epoch")
		f.advance(m, 2+w)
		f.activeAt(2 + w)
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, f.key("web.e1002.data"), va)).To(Succeed())
		Expect(va.Spec.Epoch).To(Equal(2 + w))
		volumesSay(m, computev1alpha1.ReasonVolumesReady, "")
		f.goes(&runtimev1alpha1.NetworkAttachment{}, "web.e1.eth0")
		f.goes(&runtimev1alpha1.VolumeAttachment{}, "web.e1.root")
		f.goes(&runtimev1alpha1.VolumeAttachment{}, "web.e1.data")
		f.goes(&runtimev1alpha1.MachineInstance{}, "web.e1")

		By("the holder names it no more")
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes = m.Spec.Volumes[:1] })
		Eventually(f.holder).WithArguments("data").Should(BeEmpty())
		was := f.counter("data")

		By("and names it again")
		f.update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data")) })
		volumesSay(m, computev1alpha1.ReasonVolumeNotFound, "Volume data is being deleted")
		Consistently(func(g Gomega) {
			g.Expect(f.holder("data")).To(BeEmpty())
			g.Expect(f.counter("data")).To(Equal(was))
			g.Expect(hasAttachment("b", "data")).To(BeFalse())
		}).WithTimeout(holdsFor).Should(Succeed())
	})

	It("clears a holder of which nothing else is left", func() {
		// The Machine went right after it took the epochs.
		f.newVolume("data", f.pool)
		f.setHolder("data", &storagev1alpha1.VolumeHolder{Name: "gone", UID: "gone-uid"})
		Eventually(f.holder).WithArguments("data").Should(BeEmpty())
		Expect(f.counter("data")).To(Equal(int64(1)), "the epochs stay taken")
	})

	It("has a new Machine wait for what the one before it under its name has", func() {
		m := f.started()
		grant, assignment := attached(Default, "web", "root"), f.instanceAt(Default, 1)
		f.remove(m)
		again := f.machine()
		Consistently(func(g Gomega) {
			vol := &storagev1alpha1.Volume{}
			g.Expect(k8sClient.Get(ctx, f.key("web-root"), vol)).To(Succeed())
			g.Expect(vol.Status.Holder).To(HaveValue(HaveField("UID", m.UID)))
		}).WithTimeout(holdsFor).Should(Succeed())
		f.remove(grant)
		f.remove(assignment)
		Eventually(func(g Gomega) {
			vol := &storagev1alpha1.Volume{}
			g.Expect(k8sClient.Get(ctx, f.key("web-root"), vol)).To(Succeed())
			g.Expect(vol.Status.Holder).To(HaveValue(HaveField("UID", again.UID)))
			g.Expect(attached(g, "web", "root").Spec.Epoch).To(Equal(2 + w))
		}).Should(Succeed())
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
			vol := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, f.key(volume), vol)).To(Succeed())
			// The assignment has the volume on record before its attachment is created.
			Eventually(func(g Gomega) {
				va := attached(g, "web", "data")
				g.Expect(va.UID).NotTo(Equal(was.UID))
				g.Expect(va.DeletionTimestamp).To(BeNil())
				g.Expect(va.Spec.VolumeRef.Name).To(Equal(volume))
				g.Expect(va.Spec.Epoch).To(Equal(epoch))
				g.Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(vol.UID)))
			}).Should(Succeed())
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

	Describe("a volume that is expected with a UID", func() {
		const other = types.UID("0f7e6a52-3c1d-4b8e-9a60-5d2c8b1e4f73")
		meant := func(name, volume string, uid types.UID) computev1alpha1.MachineVolume {
			v := ref(name, volume)
			v.VolumeUID = uid
			return v
		}
		both := func(is, want types.UID) string {
			return fmt.Sprintf("has the UID %s, and the Machine expects %s", is, want)
		}
		untaken := func(volume string) {
			GinkgoHelper()
			Consistently(func(g Gomega) {
				g.Expect(f.holder(volume)).To(BeEmpty())
				g.Expect(f.counter(volume)).To(BeZero())
			}).WithTimeout(holdsFor).Should(Succeed())
		}
		// again makes the Volume name anew, once somebody took it away by force.
		again := func(name string) *storagev1alpha1.Volume {
			GinkgoHelper()
			vol := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, f.key(name), vol)).To(Succeed())
			f.remove(vol)
			return f.newVolume(name, f.pool)
		}

		It("is what the Machine starts with, and no other one of its name", func() {
			vol := f.newVolume("web-root", f.pool)
			m := f.machine(func(m *computev1alpha1.Machine) {
				m.Spec.Volumes = []computev1alpha1.MachineVolume{meant("root", "web-root", other)}
			})
			f.shows(m, computev1alpha1.ReasonVolumeUIDMismatch, "volume root: Volume web-root "+both(vol.UID, other))
			untaken("web-root")
			Expect(f.status(Default, m).Epoch).To(BeZero())

			f.remove(m)
			m = f.machine(func(m *computev1alpha1.Machine) {
				m.Spec.Volumes = []computev1alpha1.MachineVolume{meant("root", "web-root", vol.UID)}
			})
			f.shows(m, computev1alpha1.ReasonDelegated, "")
			volumesSay(m, computev1alpha1.ReasonVolumesReady, "")
			Expect(f.holder("web-root")).To(Equal("web"))
		})

		It("says as before that no Volume of that name is there", func() {
			m := f.machine(func(m *computev1alpha1.Machine) {
				m.Spec.Volumes = []computev1alpha1.MachineVolume{meant("root", "web-root", other)}
			})
			f.shows(m, computev1alpha1.ReasonNoProvider, "Volume web-root does not exist")
		})

		It("is added to a Machine that runs, and given back once another one is expected", func() {
			m := f.started()
			data := f.newVolume("data", f.pool)
			expects := func(uid types.UID) {
				GinkgoHelper()
				f.update(m, func(m *computev1alpha1.Machine) {
					m.Spec.Volumes = append(m.Spec.Volumes[:1:1], meant("data", "data", uid))
				})
			}
			expects(other)
			volumesSay(m, computev1alpha1.ReasonVolumeUIDMismatch, "volume data: Volume data "+both(data.UID, other))
			untaken("data")
			Expect(hasAttachment("web", "data")).To(BeFalse())
			f.shows(m, computev1alpha1.ReasonDelegated, "")
			Expect(f.instanceAt(Default, 1).Spec.Volumes).To(HaveLen(1), "the rest goes on")

			expects(data.UID)
			volumesSay(m, computev1alpha1.ReasonVolumesReady, "")
			Expect(f.holder("data")).To(Equal("web"))
			Expect(attached(Default, "web", "data").Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(data.UID)))

			expects(other)
			volumesSay(m, computev1alpha1.ReasonVolumeUIDMismatch, both(data.UID, other))
			Eventually(f.holder).WithArguments("data").Should(BeEmpty(), "somebody else can have it")
			Expect(hasAttachment("web", "data")).To(BeFalse())
			f.shows(m, computev1alpha1.ReasonDelegated, "")
		})

		It("is not replaced by the one that was made again under its name while the VM runs", func() {
			root, data := f.newVolume("web-root", f.pool), f.newVolume("data", f.pool)
			m := f.machine(func(m *computev1alpha1.Machine) {
				m.Spec.Volumes = []computev1alpha1.MachineVolume{meant("root", "web-root", root.UID), meant("data", "data", data.UID)}
			})
			f.activeAt(1)
			volumesSay(m, computev1alpha1.ReasonVolumesReady, "")

			By("the disk that was added")
			now := again("data")
			volumesSay(m, computev1alpha1.ReasonVolumeUIDMismatch, "volume data: Volume data "+both(now.UID, data.UID))
			Eventually(hasAttachment).WithArguments("web", "data").Should(BeFalse())
			untaken("data")
			f.shows(m, computev1alpha1.ReasonDelegated, "")

			By("the boot disk, at the next epoch")
			now = again("web-root")
			volumesSay(m, computev1alpha1.ReasonVolumeUIDMismatch, "volume root: Volume web-root "+both(now.UID, root.UID))
			f.advance(m, 2+w)
			Eventually(func(g Gomega) { f.instanceAt(g, 2+w) }).Should(Succeed())
			volumesSay(m, computev1alpha1.ReasonVolumeUIDMismatch, both(now.UID, root.UID))
			untaken("web-root")
			untaken("data")
		})
	})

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
