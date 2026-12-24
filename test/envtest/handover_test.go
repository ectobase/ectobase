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
	"k8s.io/apimachinery/pkg/api/resource"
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

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// newMachine creates a Machine of class small, without interfaces, that
	// boots from an emptyDisk and has the volume data naming the Volume
	// volume, and one named as its Volume for each of more.
	newMachine := func(name, volume string, more ...string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenName}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "boot", EmptyDisk: &computev1alpha1.EmptyDiskSource{Size: resource.NewQuantity(1<<30, resource.BinarySI)}},
					{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: volume}},
				},
			},
		}
		for _, v := range more {
			m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{Name: v, VolumeRef: &computev1alpha1.LocalObjectReference{Name: v}})
		}
		Expect(central.Create(ctx, m)).To(Succeed())
		return m
	}

	expectRunning := func(m *computev1alpha1.Machine) {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
			g.Expect(m.Status.Host).NotTo(BeEmpty())
		}).Should(Succeed())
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

	// release deletes m and, as central's garbage collector would (envtest
	// runs none), its instance and attachment, then waits for its machine to
	// leave every host.
	release := func(m *computev1alpha1.Machine) {
		Expect(client.IgnoreNotFound(central.Delete(ctx, m))).To(Succeed())
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: m.Name + ".e1"}},
			&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: m.Name + ".e1.data"}},
		} {
			Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
		}
		Eventually(golden.Get).WithArguments(ctx, key(m.Name+".e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(central.Get).WithArguments(ctx, key(m.Name+".e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
	}

	// cleanup releases the Machines and deletes the Volume, leaving the hosts,
	// the cell's capacity and the backend as the golden path expects them.
	cleanup := func(vol *storagev1alpha1.Volume, machines ...*computev1alpha1.Machine) {
		for _, m := range machines {
			release(m)
		}
		Expect(central.Delete(ctx, vol)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).
			Should(Satisfy(apierrors.IsNotFound))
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

	hostOf := func(m *computev1alpha1.Machine) *fakeHost {
		for _, h := range hosts {
			if h.name == m.Status.Host {
				return h
			}
		}
		Fail("no fake host " + m.Status.Host)
		return nil
	}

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
		vol := teststorage.NewVolume(ctx, central, ns.Name, "shared")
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
			vol := teststorage.NewVolume(ctx, central, ns.Name, "shared")
			logs := teststorage.NewVolume(ctx, central, ns.Name, "logs")
			other := teststorage.NewVolume(ctx, central, ns.Name, "other")
			a := newMachine("a", vol.Name, logs.Name)
			expectRunning(a)
			h := hostOf(a)
			Expect(plugged(h, a)).To(Equal([]string{"boot", "data", "logs"}))
			old := &runtimev1alpha1.VolumeAttachment{}
			Expect(central.Get(ctx, key("a.e1.data"), old)).To(Succeed())

			leave(func(mutate func(*computev1alpha1.Machine)) {
				GinkgoHelper()
				Eventually(func(g Gomega) {
					g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
					mutate(a)
					g.Expect(central.Update(ctx, a)).To(Succeed())
				}).Should(Succeed())
			})
			Eventually(func(g Gomega) {
				va := &runtimev1alpha1.VolumeAttachment{}
				g.Expect(central.Get(ctx, key("a.e1.data"), va)).To(Succeed())
				g.Expect(va.UID).NotTo(Equal(old.UID))
				g.Expect(va.Spec.VolumeRef.Name).To(Equal(next))
				g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
				inst := &runtimev1alpha1.MachineInstance{}
				g.Expect(central.Get(ctx, key("a.e1"), inst)).To(Succeed())
				g.Expect(inst.Spec.Volumes).To(HaveLen(3))
				c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonVolumeNotPlugged), c.Message)
			}).Should(Succeed())
			Expect(plugged(h, a)).To(Equal([]string{"boot", "logs"}))
			got, err := h.machines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: string(old.Spec.InstanceUID)})
			Expect(err).NotTo(HaveOccurred())
			Expect(got.GetMachine().GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING), "the guest runs on")

			By("powering it off and on, which plugs the volume in")
			for _, p := range []computev1alpha1.Power{computev1alpha1.PowerOff, computev1alpha1.PowerOn} {
				Eventually(func(g Gomega) {
					g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
					a.Spec.Power = p
					g.Expect(central.Update(ctx, a)).To(Succeed())
				}).Should(Succeed())
				want := map[computev1alpha1.Power]computev1alpha1.MachineState{
					computev1alpha1.PowerOff: computev1alpha1.MachineStateStopped, computev1alpha1.PowerOn: computev1alpha1.MachineStateRunning}[p]
				Eventually(func(g Gomega) {
					g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
					g.Expect(a.Status.State).To(Equal(want))
				}).Should(Succeed())
			}
			Expect(plugged(h, a)).To(Equal([]string{"boot", "data", "logs"}))

			expectNothingFenced(a, vol, 1)
			release(a)
			for _, v := range []*storagev1alpha1.Volume{logs, other} {
				Expect(central.Delete(ctx, v)).To(Succeed())
			}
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
				err := central.Get(ctx, key("a.e1.data"), va)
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
		vol = teststorage.NewVolume(ctx, central, ns.Name, "handed")
		a = newMachine("a", vol.Name)
		expectRunning(a)
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Eventually(holders).WithArguments(vol).Should(Equal([]string{string(a.UID)}))
		b = newMachine("b", vol.Name)
		expectInUse(b)
		hostA = hostOf(a)
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("a.e1.data"), va)).To(Succeed())
		clientA = hostA.volumePlugin.Client(string(va.UID))
		Expect(storage.Backend.CanWrite(clientA)).To(BeTrue(), "a's client %q", clientA)
		return vol, a, b, hostA, clientA
	}

	// bReady reports whether b's attachment is Ready in central.
	bReady := func() bool {
		va := &runtimev1alpha1.VolumeAttachment{}
		return central.Get(ctx, key("b.e1.data"), va) == nil && va.Status.Phase == runtimev1alpha1.GrantPhaseReady
	}

	// deleteFirst deletes a and, as central's garbage collector would, what it
	// owns.
	deleteFirst := func(a *computev1alpha1.Machine) {
		GinkgoHelper()
		Expect(central.Delete(ctx, a)).To(Succeed())
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "a.e1"}},
			&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "a.e1.data"}},
		} {
			Expect(central.Delete(ctx, obj)).To(Succeed())
		}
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
		deleteFirst(a)
		waiting := func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
			c := meta.FindStatusCondition(a.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReleasing))
			g.Expect(c.Message).To(ContainSubstring("waiting for host %s to let go of volume %s", hostA.name, vol.Name))
		}
		Eventually(waiting).Should(Succeed(), "a says which host it waits for")
		Consistently(func(g Gomega) {
			waiting(g)
			g.Expect(bReady()).To(BeFalse(), "b's attachment is Ready while a's host has not deleted a's machine")
			g.Expect(plugged(hostA, a)).To(ContainElement("data"))
			held := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("a.e1.data"), held)).To(Succeed(), "a's attachment is held")
			g.Expect(held.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerBroker))
			g.Expect(hostLost(g, hostA)).To(BeFalse(), "a's host is there")
		}).WithTimeout(10 * time.Second).Should(Succeed())
		Expect(storage.Backend.AttachmentIDs()).To(HaveLen(1), "only a's attachment is published")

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
				fenced = central.Get(ctx, key("a.e1"), f) == nil && f.Spec.Reason == runtimev1alpha1.FenceReasonHostLost && lifecycle.Complete(f)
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
		hostA.stop()
		restarted := false
		DeferCleanup(func() {
			if !restarted {
				hostA.returnToService()
			}
		})
		deleteFirst(a)

		expectRunning(b)
		Expect(b.Status.Host).NotTo(Equal(hostA.name))
		expectFenced(ns.Name, "a.e1", runtimev1alpha1.FenceReasonHostLost, hostA.storageAddresses, runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(plugged(hostA, a)).To(ContainElement("data"), "a's machine still runs on the lost host")
		Expect(storage.Backend.Excluded(clientA)).To(BeTrue())
		attachment := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("b.e1.data"), attachment)).To(Succeed())
		hostB := hostOf(b)
		clientB := hostB.volumePlugin.Client(string(attachment.UID))
		// undisturbed reports whether b runs on where it was, with the same
		// client.
		undisturbed := func() error {
			now := &computev1alpha1.Machine{}
			if err := central.Get(ctx, client.ObjectKeyFromObject(b), now); err != nil {
				return err
			}
			if st := now.Status; st.State != computev1alpha1.MachineStateRunning || st.Epoch != 1 || st.Host != hostB.name {
				return fmt.Errorf("b is %s at epoch %d on %s", st.State, st.Epoch, st.Host)
			}
			if !slices.Contains(plugged(hostB, b), "data") {
				return errors.New("b's machine is gone, or has no disk")
			}
			if c := hostB.volumePlugin.Client(string(attachment.UID)); c != clientB || !storage.Backend.CanWrite(c) {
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
		hostA.returnToService()
		restarted = true
		Eventually(func() []string { return plugged(hostA, a) }).Should(BeNil(), "a's machine is deleted")
		for _, c := range []client.Client{central, golden} {
			Eventually(c.Get).WithArguments(ctx, key("a.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
			Eventually(c.Get).WithArguments(ctx, key("a.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		}
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(a), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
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

// watchInvariant checks invariant at every poll, every 20ms, until the spec ends,
// and returns a func that reports the first violation, if any.
func watchInvariant(invariant func() error) func() error {
	var (
		mu    sync.Mutex
		first error
	)
	wctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-tick.C:
			}
			if err := invariant(); err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
}
