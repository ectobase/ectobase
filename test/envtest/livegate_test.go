// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Live-migration capability gating (cell allocation and fencing design §4.24, plan B
// LG.5): live migration is derived from what the providers really support, and policy can
// only take it away. What is missing makes an explicit Live, which an operator asks central
// for, Blocked with the reason named; and the drain of a host moves the Machine to the
// cell's other host without its guest's memory, when its class allows that, and leaves it
// where it is otherwise. Nothing starts for the refused Live: no attempt, no target, no
// Fence, no epoch used. The positive case, every capability present, is in live_test.go.
var _ = Describe("live-migration capability gating (§4.24)", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "livegate-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// withoutWriterHandoff makes the golden storage provider stop
	// advertising the writer handoff until the spec ends.
	withoutWriterHandoff := func() {
		GinkgoHelper()
		// The golden VolumePool reports writer-handoff exactly when the provider can.
		poolCapable := func(capable bool) {
			Eventually(func(g Gomega) {
				vp := &storagev1alpha1.VolumePool{}
				g.Expect(central.Get(ctx, client.ObjectKey{Name: storage.Pool}, vp)).To(Succeed())
				g.Expect(slices.Contains(vp.Status.Capabilities, storagev1alpha1.VolumePoolCapabilityWriterHandoff)).To(Equal(capable))
			}).Should(Succeed())
		}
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
		GinkgoHelper()
		set := func(value string) {
			for _, h := range hosts {
				h.rt.SetCapability(capability.LiveMigration, value)
			}
			Eventually(func(g Gomega) {
				for _, h := range hosts {
					host := &runtimev1alpha1.Host{}
					g.Expect(h.client.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
					g.Expect(host.Labels[runtimev1alpha1.LabelLiveMigration] == "true").To(Equal(value == "true"), "host %s", h.name)
				}
			}).Should(Succeed())
		}
		DeferCleanup(set, "true")
		set("")
	}
	createClass := func(name string, modes ...computev1alpha1.MigrationMode) string {
		GinkgoHelper()
		class := machineClass(name, "1", "1Gi")
		class.Spec.Migration = &computev1alpha1.MachineClassMigration{Modes: modes}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		return name
	}
	createNetworkClass := func(name string) string {
		GinkgoHelper()
		class := &networkingv1alpha1.NetworkAttachmentClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: "evpn", LiveMigration: false},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		return name
	}

	// blockedLive asks central to migrate m, at its first run, Live, and expects the request
	// Blocked naming refusal, with nothing started for it; then it takes the request back.
	blockedLive := func(m *computev1alpha1.Machine, refusal string) {
		GinkgoHelper()
		annotate(m, computev1alpha1.AnnotationMigrateMode, string(computev1alpha1.MigrationModeLive))
		annotate(m, computev1alpha1.AnnotationMigrate, "1")
		blocked := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionMigration)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked), c.Message)
			g.Expect(c.Message).To(HavePrefix("Live was asked for, but "))
			g.Expect(c.Message).To(ContainSubstring(refusal))
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			if st := got.Status.Migration; st != nil {
				g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
				g.Expect(st.LiveAttempts).To(BeZero())
				g.Expect(st.LastAttemptEpoch).To(BeZero(), "no epoch is burned")
			}
			instances, fences := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.FenceList{}
			g.Expect(central.List(ctx, instances, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(instances.Items).To(HaveLen(1), "no target exists")
			g.Expect(central.List(ctx, fences, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(fences.Items).To(BeEmpty())
			e := recordOf(g, m)
			g.Expect(e.Epoch).To(Equal(runEpoch(1)))
			g.Expect(e.LastEpoch).To(BeZero())
		}
		Eventually(blocked).WithTimeout(migrationTimeout).Should(Succeed())
		Consistently(blocked).WithTimeout(5 * time.Second).Should(Succeed())
		annotate(m, computev1alpha1.AnnotationMigrate, "")
		annotate(m, computev1alpha1.AnnotationMigrateMode, "")
	}
	// movesOffline drains the host of m, at its first run in state, and expects it to go on
	// at the cell's other host without its guest's memory: no live migration was ever on
	// record, its first run was released before the next had anything, nothing was fenced,
	// and the host reports Drained. Then it takes the drain back.
	movesOffline := func(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, state computev1alpha1.MachineState) *computev1alpha1.Machine {
		GinkgoHelper()
		source := hostNamed(hosts, m.Status.Host)
		violation, live := watchHolds(vol, m, goldenHosts, goldenHosts), watchLive(m)
		setDrain(source, true)
		DeferCleanup(undrain, source)
		m = waitState(m, 2, state)
		Expect(m.Status.Host).To(Equal(otherHost(source).name))
		Expect(live()).To(BeFalse(), "a live migration was begun")
		Expect(runOf(Default, m, 2).Spec.Migration).To(BeNil(), "it received no guest")
		expectRunReleased(m, 1)
		expectNothingFenced(m, vol, 2)
		expectRoute(m, 2)
		Eventually(func(g Gomega) {
			d := drainedOf(g, source)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionTrue), d.Message)
		}).WithTimeout(migrationTimeout).Should(Succeed())
		undrain(source)
		Expect(violation()).NotTo(HaveOccurred())
		return m
	}

	writerHandoff := fmt.Sprintf("does not support writer handoff (%s); request Offline", capability.VolumeWriterHandoff)
	// gate is what a Machine lacks to go live: set makes it so, and returns the classes of
	// the Machine, and refusal is what central says of m then.
	type gate struct {
		set     func() (class, netClass string)
		refusal func(m *computev1alpha1.Machine) string
	}
	small := func(set func()) func() (string, string) {
		return func() (string, string) { set(); return "small", "evpn" }
	}
	DescribeTable("refuses an explicit Live of a Machine, and moves it off a drained host without its guest's memory, if",
		func(gt gate) {
			class, netClass := gt.set()
			vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
			m := waitRunning(createMachineOn(ns.Name, "gated", class, netClass, goldenOnly, dataVolume(vol.Name)), 1)
			releaseAtEnd(m, vol, goldenHosts)
			expectRoute(m, 1)
			blockedLive(m, gt.refusal(m))
			movesOffline(m, vol, computev1alpha1.MachineStateRunning)
		},
		Entry("its class allows only Offline", gate{
			set: func() (string, string) {
				return createClass("offline-only", computev1alpha1.MigrationModeOffline), "evpn"
			},
			refusal: func(*computev1alpha1.Machine) string { return "class offline-only does not allow Live" },
		}),
		Entry("its network class refuses it", gate{
			set: func() (string, string) {
				return createClass("live-or-offline", computev1alpha1.MigrationModeLive, computev1alpha1.MigrationModeOffline), createNetworkClass("evpn-pinned")
			},
			refusal: func(*computev1alpha1.Machine) string {
				return "network attachment gated.e1.eth0 is of network class evpn-pinned, which does not allow live migration"
			},
		}),
		Entry("the network provider cannot hold its grant from two hosts", gate{
			set: small(func() { network.DenyLiveMigration(key("gated.e1.eth0")) }),
			refusal: func(*computev1alpha1.Machine) string {
				return "network attachment gated.e1.eth0 cannot be held from two hosts: its network provider does not support the transfer"
			},
		}),
		Entry("its storage provider lacks the writer handoff, although the VolumeClass allows live migration", gate{
			set: small(withoutWriterHandoff),
			refusal: func(*computev1alpha1.Machine) string {
				return "volume attachment gated.e1.data: the storage provider of volume pool " + storage.Pool + " " + writerHandoff
			},
		}),
		Entry("the MachineRuntime has live migration disabled, as Cloud Hypervisor by default", gate{
			set: small(withoutRuntimeLiveMigration),
			refusal: func(m *computev1alpha1.Machine) string {
				return fmt.Sprintf("host %s does not support live migration: its MachineRuntime lacks %s", m.Status.Host, capability.LiveMigration)
			},
		}),
	)

	It("moves a stopped Machine off a drained host, and it stays stopped", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "stop", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		power(m, computev1alpha1.PowerOff)
		m = waitState(m, 1, computev1alpha1.MachineStateStopped)
		movesOffline(m, vol, computev1alpha1.MachineStateStopped)
	})

	It("moves a Machine without its guest's memory once no host of its migration group has room for it", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "group", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		other := otherHost(hostNamed(hosts, m.Status.Host))
		group := func(group string) {
			GinkgoHelper()
			other.rt.SetMigrationGroup(group)
			Eventually(func(g Gomega) {
				host := &runtimev1alpha1.Host{}
				g.Expect(other.client.Get(ctx, client.ObjectKey{Name: other.name}, host)).To(Succeed())
				g.Expect(host.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, group))
			}).Should(Succeed())
		}
		DeferCleanup(group, "fake")
		group("other-rack")
		movesOffline(m, vol, computev1alpha1.MachineStateRunning)
	})

	It("refuses an explicit Live of a Machine whose guest lacks a disk that its target would have, and the disk is there after a move without the memory", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		extra := teststorage.NewVolume(ctx, central, ns.Name, "extra")
		m := waitRunning(machineWith(ns.Name, "added", "small", vol, goldenOnly), 1)
		DeferCleanup(deleteVolume, extra)
		releaseAtEnd(m, vol, goldenHosts)
		disks := func(n int64) []string {
			GinkgoHelper()
			x := runOf(Default, m, n)
			var names []string
			for _, v := range machineAt(Default, hostNamed(hosts, x.Spec.HostRef.Name), m, n).GetVolumes() {
				names = append(names, v.GetName())
			}
			return names
		}
		before := disks(1)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{Name: "extra", VolumeRef: &computev1alpha1.LocalObjectReference{Name: extra.Name}})
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			c := meta.FindStatusCondition(runOf(g, m, 1).Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonVolumeNotPlugged), c.Message)
		}).Should(Succeed())
		Expect(disks(1)).To(ConsistOf(before), "nothing is plugged into the running guest")

		blockedLive(m, "the target would have a disk the guest lacks: ")
		m = movesOffline(m, vol, computev1alpha1.MachineStateRunning)
		Expect(disks(2)).To(ConsistOf(append(before, "extra")))
	})

	DescribeTable("leaves a Machine on a drained host, which is not Drained then, if its class",
		func(set func() string, why string) {
			class := set()
			vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
			m := waitRunning(machineWith(ns.Name, "stays", class, vol, goldenOnly), 1)
			releaseAtEnd(m, vol, goldenHosts)
			h := hostNamed(hosts, m.Status.Host)
			violation, live := watchHolds(vol, m, goldenHosts, goldenHosts), watchLive(m)

			setDrain(h, true)
			DeferCleanup(undrain, h)
			stays := func(g Gomega) {
				c := localRecovery(g, m)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonAwaitingOperator))
				g.Expect(c.Message).To(HavePrefix("epoch 2 stays on host " + h.name + ", which is drained: "))
				g.Expect(c.Message).To(ContainSubstring(why))
				g.Expect(c.Message).To(ContainSubstring("the class does not allow Offline"))
				d := drainedOf(g, h)
				g.Expect(d).NotTo(BeNil())
				g.Expect(d.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(d.Message).To(ContainSubstring("1 instance(s)"))
				e := recordOf(g, m)
				g.Expect(e.Epoch).To(Equal(runEpoch(1)))
				g.Expect(e.LastEpoch).To(BeZero())
			}
			Eventually(stays).WithTimeout(migrationTimeout).Should(Succeed())
			Consistently(stays).WithTimeout(3 * time.Second).Should(Succeed())
			Expect(waitRunning(m, 1).Status.Host).To(Equal(h.name))

			undrain(h)
			Eventually(func(g Gomega) { g.Expect(localRecovery(g, m)).To(BeNil(), "it goes once nothing asks") }).Should(Succeed())
			Expect(live()).To(BeFalse())
			Expect(violation()).NotTo(HaveOccurred())
		},
		Entry("never migrates", func() string { return createClass("pinned") }, "class pinned does not allow Live"),
		Entry("allows only Live, and its storage provider lacks the writer handoff", func() string {
			withoutWriterHandoff()
			return createClass("live-only", computev1alpha1.MigrationModeLive)
		}, writerHandoff),
	)

	It("starts nothing on a host that lacks the CAs its cell counts on and moves nothing live from it, while its Machine runs on", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "cas", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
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
				a := &runtimev1alpha1.MachineInstance{}
				g.Expect(central.Get(ctx, assignmentKey(m), a)).To(Succeed())
				g.Expect(slices.Contains(a.Status.HostCapabilities, runtimev1alpha1.HostCapabilityLiveMigration)).To(Equal(live))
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
		releaseMachine(other, hosts)
	})
})
