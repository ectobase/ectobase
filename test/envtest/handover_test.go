// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// These specs hand a Volume from one Machine to another and check, on the
// fake hosts, that no two machines ever have its disk plugged at once: the
// next holder runs only once the previous one's host has let the disk go, or,
// if that host is lost, once the backend has cut it off.
var _ = Describe("Volume handover", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	// newMachine creates a Machine of class small, without interfaces, that
	// boots from a Volume of its own and has the volume data naming the Volume
	// volume, and one named as its Volume for each of more. It goes with the spec: one that a
	// failed spec left would take the room of the next ones.
	newMachine := func(name, volume string, more ...string) *computev1alpha1.Machine {
		boot := dataVolume(teststorage.NewVolume(ctx, central, ns.Name, ownVolume(name)).Name)
		boot.Name = "boot"
		volumes := []computev1alpha1.MachineVolume{boot, dataVolume(volume)}
		for _, v := range more {
			volumes = append(volumes, computev1alpha1.MachineVolume{Name: v, VolumeRef: &computev1alpha1.LocalObjectReference{Name: v}})
		}
		m := createMachineOn(ns.Name, name, "small", "", goldenOnly, volumes...)
		DeferCleanup(func() { releaseMachine(m, hosts) })
		return m
	}
	// newVolume creates a Volume that goes with the spec, after the Machines made since.
	newVolume := func(name string) *storagev1alpha1.Volume {
		vol := teststorage.NewVolume(ctx, central, ns.Name, name)
		DeferCleanup(deleteVolume, vol)
		return vol
	}

	expectRunning := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		waitRunning(m, 1).DeepCopyInto(m)
	}

	expectInUse := func(m *computev1alpha1.Machine) {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionVolumesReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeInUse))
		}).Should(Succeed())
	}

	// plugs returns the machines, on every fake host, that have vol's disk
	// plugged, a volume whose connection is vol's: each one's Machine UID, with
	// the storage backend's name for the disk's client.
	plugs := func(vol *storagev1alpha1.Volume) (uids, clients []string, err error) {
		for _, h := range hosts {
			resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
			if err != nil {
				return nil, nil, err
			}
			for _, machine := range resp.GetMachines() {
				for _, v := range machine.GetVolumes() {
					if id, ok := diskAttachment(h, v.GetDevice(), vol); ok {
						uids = append(uids, machine.GetRef().GetMachineId())
						clients = append(clients, h.volumePlugin.Client(id))
					}
				}
			}
		}
		return uids, clients, nil
	}

	// holders returns the Machine UIDs of the machines that have vol's disk
	// plugged, sorted.
	holders := func(vol *storagev1alpha1.Volume) ([]string, error) {
		uids, _, err := plugs(vol)
		slices.Sort(uids)
		return uids, err
	}

	// singleWriter is the invariant: at most one machine has vol's disk plugged,
	// not counting one on a lost host whose client the backend has excluded.
	singleWriter := func(vol *storagev1alpha1.Volume) func() error {
		return func() error {
			all, clients, err := plugs(vol)
			if err != nil {
				return nil // a failed poll proves nothing either way
			}
			var uids []string
			for i, uid := range all {
				if !storage.Backend.Excluded(clients[i]) {
					uids = append(uids, uid)
				}
			}
			if len(uids) > 1 {
				return fmt.Errorf("machines %v have Volume %s plugged at once", uids, vol.Name)
			}
			return nil
		}
	}

	// cleanup releases the Machines and deletes the Volume, leaving the hosts,
	// the cell's capacity and the backend as the golden path expects them.
	cleanup := func(vol *storagev1alpha1.Volume, machines ...*computev1alpha1.Machine) {
		for _, m := range machines {
			releaseMachine(m, hosts)
		}
		deleteVolume(vol)
		Eventually(func(g Gomega) {
			uids, err := holders(vol)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(uids).To(BeEmpty())
			for _, h := range hosts {
				resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(resp.GetMachines()).To(BeEmpty(), h.name)
			}
		}).Should(Succeed())
	}

	hostOf := func(m *computev1alpha1.Machine) *fakeHost { return hostNamed(hosts, m.Status.Host) }

	// plugged returns the disks m's machine has plugged on h, or nil while h
	// has no machine of m.
	plugged := func(h *fakeHost, m *computev1alpha1.Machine) []string {
		resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
		Expect(err).NotTo(HaveOccurred())
		for _, machine := range resp.GetMachines() {
			if machine.GetRef().GetMachineId() != string(m.UID) {
				continue
			}
			names := []string{}
			for _, v := range machine.GetVolumes() {
				names = append(names, v.GetName())
			}
			slices.Sort(names)
			return names
		}
		return nil
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "handover-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("hot-unplugs a Volume removed from a running Machine before the next Machine runs on it", func() {
		vol := newVolume("shared")
		a := newMachine("a", vol.Name)
		expectRunning(a)
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Eventually(holders).WithArguments(vol).Should(Equal([]string{string(a.UID)}))
		b := newMachine("b", vol.Name)
		expectInUse(b)
		violation := watchInvariant(singleWriter(vol))

		By("removing the Volume from the running Machine")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
			a.Spec.Volumes = a.Spec.Volumes[:1]
			g.Expect(central.Update(ctx, a)).To(Succeed())
		}).Should(Succeed())

		expectRunning(b)
		Eventually(holders).WithArguments(vol).Should(Equal([]string{string(b.UID)}))
		Expect(plugged(hostOf(a), a)).To(Equal([]string{"boot"}), "the first machine runs on, the disk unplugged")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
		Expect(a.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
		Expect(violation()).NotTo(HaveOccurred())

		cleanup(vol, a, b)
		Expect(violation()).NotTo(HaveOccurred())
	})

	// Each entry has the attachment of one volume end while the instance is to
	// keep a volume of that name, and the guest is to run on.
	DescribeTable("takes one volume from a running Machine, which runs on with the others, and gives it the next",
		func(leave func(change func(func(*computev1alpha1.Machine))), next string) {
			vol := newVolume("shared")
			logs := newVolume("logs")
			other := newVolume("other")
			a := newMachine("a", vol.Name, logs.Name)
			expectRunning(a)
			h := hostOf(a)
			Expect(plugged(h, a)).To(Equal([]string{"boot", "data", "logs"}))
			old := volumeGrant(Default, a, 1)

			leave(func(mutate func(*computev1alpha1.Machine)) {
				GinkgoHelper()
				Eventually(func(g Gomega) {
					g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
					mutate(a)
					g.Expect(central.Update(ctx, a)).To(Succeed())
				}).Should(Succeed())
			})
			Eventually(func(g Gomega) {
				va := volumeGrant(g, a, 1)
				g.Expect(va.UID).NotTo(Equal(old.UID))
				g.Expect(va.Spec.VolumeRef.Name).To(Equal(next))
				g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
				inst := runOf(g, a, 1)
				g.Expect(inst.Spec.Volumes).To(HaveLen(3))
				c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonVolumeNotPlugged), c.Message)
			}).Should(Succeed())
			Expect(plugged(h, a)).To(Equal([]string{"boot", "logs"}))
			Expect(machineAt(Default, h, a, 1).GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING), "the guest runs on")

			By("powering it off and on, which plugs the volume in")
			power(a, computev1alpha1.PowerOff)
			waitState(a, 1, computev1alpha1.MachineStateStopped)
			power(a, computev1alpha1.PowerOn)
			expectRunning(a)
			Expect(plugged(h, a)).To(Equal([]string{"boot", "data", "logs"}))

			expectNothingFenced(a, vol, 1)
			releaseMachine(a, hosts)
			deleteVolume(logs)
			deleteVolume(other)
			cleanup(vol)
		},
		Entry("another Volume under its name", func(change func(func(*computev1alpha1.Machine))) {
			change(func(m *computev1alpha1.Machine) { m.Spec.Volumes[1].VolumeRef.Name = "other" })
		}, "other"),
		Entry("removed and added again at once", func(change func(func(*computev1alpha1.Machine))) {
			var data computev1alpha1.MachineVolume
			change(func(m *computev1alpha1.Machine) {
				data = *m.Spec.Volumes[1].DeepCopy()
				m.Spec.Volumes = slices.Delete(m.Spec.Volumes, 1, 2)
			})
			Eventually(func(g Gomega) {
				va := &runtimev1alpha1.VolumeAttachment{}
				err := central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "a.e1.data"}, va)
				g.Expect(apierrors.IsNotFound(err) || !va.DeletionTimestamp.IsZero()).To(BeTrue(), "%v", err)
			}).WithPolling(5 * time.Millisecond).Should(Succeed())
			change(func(m *computev1alpha1.Machine) { m.Spec.Volumes = slices.Insert(m.Spec.Volumes, 1, data) })
		}, "shared"),
		Entry("its attachment deleted by hand", func(func(func(*computev1alpha1.Machine))) {
			Expect(central.Delete(ctx, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "a.e1.data"}})).To(Succeed())
		}, "shared"),
	)

	// handedOver creates a, which runs on a Volume, and b, which waits for it.
	// It returns them with the Volume, a's host, and its client there.
	handedOver := func() (vol *storagev1alpha1.Volume, a, b *computev1alpha1.Machine, hostA *fakeHost, clientA string) {
		GinkgoHelper()
		vol = newVolume("handed")
		a = newMachine("a", vol.Name)
		expectRunning(a)
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Eventually(holders).WithArguments(vol).Should(Equal([]string{string(a.UID)}))
		b = newMachine("b", vol.Name)
		expectInUse(b)
		hostA = hostOf(a)
		clientA = hostA.volumePlugin.Client(volumeGrant(Default, a, 1).BackendAttachmentID())
		Expect(storage.Backend.CanWrite(clientA)).To(BeTrue(), "a's client %q", clientA)
		return vol, a, b, hostA, clientA
	}

	// bReady reports whether the attachment of b's first run is Ready in its cell.
	bReady := func() bool {
		va := &runtimev1alpha1.VolumeAttachment{}
		return golden.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: fmt.Sprintf("b.e%d.data", runEpoch(1))}, va) == nil && va.Status.Phase == runtimev1alpha1.GrantPhaseReady
	}

	It("hands a Volume over only once the deleted holder's host has deleted its machine", func() {
		vol, a, b, hostA, _ := handedOver()
		violation := watchInvariant(func() error {
			if err := singleWriter(vol)(); err != nil {
				return err
			}
			if bReady() && plugged(hostA, a) != nil {
				return fmt.Errorf("b's attachment is Ready while a's machine still exists on %s", hostA.name)
			}
			return nil
		})

		By("deleting the first Machine, whose host is there but cannot delete its machine")
		hostA.keepMachines(true)
		DeferCleanup(hostA.keepMachines, false)
		Expect(central.Delete(ctx, a.DeepCopy())).To(Succeed())
		waiting := func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
			c := meta.FindStatusCondition(a.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReleasing))
			g.Expect(c.Message).To(And(ContainSubstring("waiting for cell %s to let go of", goldenName), ContainSubstring("volume %s", vol.Name)))
		}
		Eventually(waiting).Should(Succeed(), "a says which cell it waits for")
		Consistently(func(g Gomega) {
			waiting(g)
			g.Expect(bReady()).To(BeFalse(), "b's attachment is Ready while a's host has not deleted a's machine")
			g.Expect(plugged(hostA, a)).To(ContainElement("data"))
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "a.e1.data"}, &runtimev1alpha1.VolumeAttachment{})).To(Succeed(), "a's attachment is held")
			g.Expect(letGo(volumeGrant(g, a, 1))).To(BeFalse(), "and so is that of its run")
			g.Expect(hostLost(g, hostA)).To(BeFalse(), "a's host is there")
		}).WithTimeout(10 * time.Second).Should(Succeed())
		Expect(usableHolders(vol, hosts)).To(Equal([]string{hostA.name + "/" + string(a.UID)}), "only a's attachment is published")

		By("the host deleting the machine after all")
		hostA.keepMachines(false)

		expectRunning(b)
		Eventually(holders).WithArguments(vol).Should(Equal([]string{string(b.UID)}))
		Expect(plugged(hostA, a)).To(BeNil(), "a's machine is deleted")
		expectNothingFenced(a, vol, 1)
		Expect(violation()).NotTo(HaveOccurred())

		cleanup(vol, a, b)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("hands the Volume of a deleted Machine whose host is lost over only once that host is fenced", func() {
		vol, a, b, hostA, clientA := handedOver()
		fenced := false // only the watch uses it
		violation := watchInvariant(func() error {
			if err := singleWriter(vol)(); err != nil {
				return err
			}
			ready := bReady()
			if !fenced {
				f := &runtimev1alpha1.Fence{}
				fenced = golden.Get(ctx, runKey(a, 1), f) == nil && f.Spec.Reason == runtimev1alpha1.FenceReasonHostLost && lifecycle.Complete(f)
			}
			if ready && !fenced {
				return errors.New("b's attachment is Ready before the Fence of a's lost host is Complete")
			}
			if fenced && storage.Backend.CanWrite(clientA) {
				return errors.New("a's client can write after its Fence is Complete")
			}
			return nil
		})

		By("stopping the first Machine's computelet, then deleting the Machine")
		back := away(hostA)
		Expect(central.Delete(ctx, a.DeepCopy())).To(Succeed())

		expectRunning(b)
		Expect(b.Status.Host).NotTo(Equal(hostA.name))
		expectFenced(golden, runKey(a, 1), runtimev1alpha1.FenceReasonHostLost, hostA.storageAddresses, runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(plugged(hostA, a)).To(ContainElement("data"), "a's machine still runs on the lost host")
		Expect(storage.Backend.Excluded(clientA)).To(BeTrue())
		attachment := volumeGrant(Default, b, 1).BackendAttachmentID()
		hostB := hostOf(b)
		clientB := hostB.volumePlugin.Client(attachment)
		// undisturbed reports whether b runs on where it was, with the same
		// client.
		undisturbed := func() error {
			now := &computev1alpha1.Machine{}
			if err := central.Get(ctx, client.ObjectKeyFromObject(b), now); err != nil {
				return err
			}
			if st := now.Status; st.State != computev1alpha1.MachineStateRunning || st.Epoch != 1 || st.ExecutionEpoch != runEpoch(1) || st.Host != hostB.name {
				return fmt.Errorf("b is %s at epoch %d, run at %d, on %s", st.State, st.Epoch, st.ExecutionEpoch, st.Host)
			}
			if !slices.Contains(plugged(hostB, b), "data") {
				return errors.New("b's machine is gone, or has no disk")
			}
			if c := hostB.volumePlugin.Client(attachment); c != clientB || !storage.Backend.CanWrite(c) {
				return fmt.Errorf("b's client was %s, and is %q now; it can write: %t", clientB, c, storage.Backend.CanWrite(c))
			}
			return nil
		}
		Expect(undisturbed()).To(Succeed())

		By("the lost host coming back, which lets go of what a had")
		returning := true
		var mu sync.Mutex
		disturbed := watchInvariant(func() error {
			mu.Lock()
			defer mu.Unlock()
			if !returning {
				return nil
			}
			return undisturbed()
		})
		back()
		releaseMachine(a, hosts)
		Expect(holders(vol)).To(Equal([]string{string(b.UID)}))
		mu.Lock()
		returning = false
		mu.Unlock()
		Expect(disturbed()).NotTo(HaveOccurred())
		Expect(violation()).NotTo(HaveOccurred())

		cleanup(vol, a, b)
		Expect(violation()).NotTo(HaveOccurred())
	})
})
