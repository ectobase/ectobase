// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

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
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Live-migration capability gating (cell allocation and fencing design
// §4.24, plan B LG.5): live migration is derived from what the providers
// really support, and policy can only take it away. A VolumeClass that
// allows live migration over a storage provider without the writer handoff,
// or a MachineRuntime with live migration disabled (Cloud Hypervisor's
// default), makes an explicit Live Blocked with the missing capability
// named, and lets Auto move the Machine Offline when its class allows it;
// nothing starts for the refused Live: no attempt, no target, no Fence, no
// burned epoch. The positive case, every capability present, is the
// migration specs' live move (migration_test.go).
var _ = Describe("live-migration capability gating (§4.24)", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	goldenHosts := func() []*fakeHost { return hosts }
	liveMode := map[string]string{computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeLive)}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "livegate-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// poolCapable waits until the golden VolumePool reports writer-handoff
	// exactly when capable.
	poolCapable := func(capable bool) {
		Eventually(func(g Gomega) {
			vp := &storagev1alpha1.VolumePool{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: storage.Pool}, vp)).To(Succeed())
			g.Expect(slices.Contains(vp.Status.Capabilities, storagev1alpha1.VolumePoolCapabilityWriterHandoff)).To(Equal(capable))
		}).Should(Succeed())
	}
	// withoutWriterHandoff makes the golden storage provider stop
	// advertising the writer handoff until the spec ends.
	withoutWriterHandoff := func() {
		storage.Backend.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "")
		DeferCleanup(func() {
			storage.Backend.SetCapability(volumeprovider.CapabilityVolumeWriterHandoff, "true")
			poolCapable(true)
		})
		poolCapable(false)
	}
	// withoutRuntimeLiveMigration makes every golden host's MachineRuntime
	// stop advertising live migration, as Cloud Hypervisor's provider does
	// with live migration disabled, until the spec ends.
	withoutRuntimeLiveMigration := func() {
		for _, h := range hosts {
			h.rt.SetCapability(capability.LiveMigration, "")
		}
		hostLabels := func(want bool) {
			Eventually(func(g Gomega) {
				for _, h := range hosts {
					host := &runtimev1alpha1.Host{}
					g.Expect(h.client.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
					g.Expect(host.Labels[runtimev1alpha1.LabelLiveMigration] == "true").To(Equal(want), "host %s", h.name)
				}
			}).Should(Succeed())
		}
		DeferCleanup(func() {
			for _, h := range hosts {
				h.rt.SetCapability(capability.LiveMigration, "true")
			}
			hostLabels(true)
		})
		hostLabels(false)
	}
	createClass := func(name string, modes ...computev1alpha1.MigrationMode) {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Migration: &computev1alpha1.MachineClassMigration{Modes: modes},
			},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
	}
	// blockedLive asks m, running at epoch 1, to migrate Live, and expects
	// the request Blocked naming refusal, with nothing started for it; then
	// it takes the request back.
	blockedLive := func(m *computev1alpha1.Machine, refusal string) {
		annotateMigrate(m, 1, liveMode)
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked), c.Message)
			g.Expect(c.Message).To(HavePrefix("Live was asked for, but "))
			g.Expect(c.Message).To(ContainSubstring(refusal))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			if st := got.Status.Migration; st != nil {
				g.Expect(st.LiveAttempts).To(BeZero())
				g.Expect(st.LastAttemptEpoch).To(BeZero(), "no epoch is burned")
			}
			g.Expect(apierrors.IsNotFound(central.Get(ctx, key(m.Name+".e2"), &runtimev1alpha1.MachineInstance{}))).To(BeTrue(), "no target exists")
			g.Expect(apierrors.IsNotFound(central.Get(ctx, key(m.Name+".e1"), &runtimev1alpha1.Fence{}))).To(BeTrue(), "no Fence exists")
		}).WithTimeout(5 * time.Second).Should(Succeed())
		annotateMigrate(m, 0, nil)
	}
	// offlineUnderAuto asks m, running at epoch 1, to migrate under Auto, and
	// expects it moved Offline with no live attempt, its condition naming
	// refusal, and its old epoch released.
	offlineUnderAuto := func(m *computev1alpha1.Machine, refusal string) *computev1alpha1.Machine {
		annotateMigrate(m, 1, nil)
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded), c.Message)
			g.Expect(c.Message).To(HavePrefix("offline (live refused: "))
			g.Expect(c.Message).To(ContainSubstring(refusal))
			g.Expect(st.LiveAttempts).To(BeZero())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		m = waitRunning(m, 2)
		expectReleased(m, 1, 2)
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key(m.Name+".e2"), inst)).To(Succeed())
		Expect(inst.Spec.Role).To(Equal(runtimev1alpha1.RoleActive), "no live target was ever made")
		return m
	}
	writerHandoff := fmt.Sprintf("does not support writer handoff (%s); request Offline", capability.VolumeWriterHandoff)

	It("refuses an explicit Live of a Machine whose VolumeClass allows it over a provider without the writer handoff, and moves it Offline under Auto", func() {
		withoutWriterHandoff()
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "wh", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("wh.e1.data"), va)).To(Succeed())
			g.Expect(va.Status.LiveMigration).To(BeFalse())
			g.Expect(va.Status.LiveMigrationRefusal).To(Equal(runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff))
		}).Should(Succeed())

		By("an explicit Live: Blocked, naming the attachment and the capability")
		blockedLive(m, "volume attachment wh.e1.data: the storage provider of volume pool "+storage.Pool+" "+writerHandoff)

		By("Auto: Offline, the class allowing it")
		m = offlineUnderAuto(m, writerHandoff)
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("moves a Machine Offline whose guest lacks a disk that its target would have, and the disk is there after it", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		extra := teststorage.NewVolume(ctx, central, ns.Name, "extra")
		m := waitRunning(liveMachine(ns.Name, "added", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		disks := func(epoch int64) []string {
			GinkgoHelper()
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(central.Get(ctx, key(fmt.Sprintf("%s.e%d", m.Name, epoch)), inst)).To(Succeed())
			for _, h := range hosts {
				got, err := h.machines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: string(inst.UID)})
				if err != nil {
					continue
				}
				var names []string
				for _, v := range got.GetMachine().GetVolumes() {
					names = append(names, v.GetName())
				}
				return names
			}
			return nil
		}
		before := disks(1)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			added := *m.Spec.Volumes[len(m.Spec.Volumes)-1].DeepCopy()
			added.Name, added.VolumeRef = "extra", &computev1alpha1.LocalObjectReference{Name: extra.Name}
			m.Spec.Volumes = append(m.Spec.Volumes, added)
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("added.e1"), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonVolumeNotPlugged), c.Message)
		}).Should(Succeed())
		Expect(disks(1)).To(ConsistOf(before), "nothing is plugged into the running guest")

		refusal := "the target would have a disk the guest lacks: "
		blockedLive(m, refusal)
		m = offlineUnderAuto(m, refusal)
		Expect(disks(2)).To(ConsistOf(append(before, "extra")))
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		deleteVolume(extra)
	})

	It("blocks Auto for a Machine whose class allows no Offline, over a provider without the writer handoff", func() {
		withoutWriterHandoff()
		createClass("live-only", computev1alpha1.MigrationModeLive)
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "lo", "live-only", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)

		annotateMigrate(m, 1, nil)
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked), c.Message)
			g.Expect(c.Message).To(ContainSubstring(writerHandoff))
			g.Expect(c.Message).To(HaveSuffix(", and the class does not allow Offline"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		got := &computev1alpha1.Machine{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(Equal(int64(1)))
		annotateMigrate(m, 0, nil)
		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
	})

	It("refuses an explicit Live where the MachineRuntime has live migration disabled, as Cloud Hypervisor by default, and moves the Machine Offline under Auto", func() {
		withoutRuntimeLiveMigration()
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "chd", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		hostRefusal := fmt.Sprintf("host %s does not support live migration: its MachineRuntime lacks %s", m.Status.Host, capability.LiveMigration)

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("chd.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.Host).NotTo(BeEmpty())
			g.Expect(inst.Status.HostCapabilities).NotTo(ContainElement(runtimev1alpha1.HostCapabilityLiveMigration), "central sees the host's capability gone")
		}).Should(Succeed())

		By("an explicit Live: Blocked, naming the host and the capability")
		blockedLive(m, hostRefusal)

		By("Auto: Offline")
		m = offlineUnderAuto(m, hostRefusal)
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("starts nothing on a host that lacks the CAs its cell counts on and moves nothing live from it, while its Machine runs on", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "cas", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		h := hostNamed(hosts, m.Status.Host)
		says := func(status metav1.ConditionStatus, reason string, live bool) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				host := &runtimev1alpha1.Host{}
				g.Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
				c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(status), c.Message)
				g.Expect(c.Reason).To(Equal(reason), c.Message)
				g.Expect(host.Labels[runtimev1alpha1.LabelLiveMigration] == "true").To(Equal(live))
				inst := &runtimev1alpha1.MachineInstance{}
				g.Expect(central.Get(ctx, key("cas.e1"), inst)).To(Succeed())
				g.Expect(slices.Contains(inst.Status.HostCapabilities, runtimev1alpha1.HostCapabilityLiveMigration)).To(Equal(live))
			}).Should(Succeed())
		}
		DeferCleanup(func() {
			h.rt.SetTrustNumber(fakeHostTrust)
			says(metav1.ConditionTrue, runtimev1alpha1.ReasonReady, true)
		})
		h.rt.SetTrustNumber(0)
		broker, err := client.New(goldenEnv.BrokerConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() error {
			id := &runtimev1alpha1.CellIdentity{}
			if err := broker.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
				return err
			}
			id.Status.TrustConfirmed = max(id.Status.TrustConfirmed, 1)
			return broker.Status().Update(ctx, id)
		}).Should(Succeed())
		says(metav1.ConditionFalse, runtimev1alpha1.ReasonTrustBehind, false)

		blockedLive(m, "or the newest CAs of its cell")
		other := waitRunning(createMachine(ns.Name, "elsewhere", "small", goldenOnly), 1)
		Expect(other.Status.Host).NotTo(Equal(h.name))
		Expect(waitRunning(m, 1).Status.Host).To(Equal(h.name))
		releaseMachine(other, 1, golden, hosts)
	})
})
