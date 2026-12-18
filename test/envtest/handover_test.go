// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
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
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// These specs hand a Volume from one Machine to another and check, on the
// fake hosts, that no two machines ever have its disk plugged at once: the
// next holder runs only once the previous one's host has let the disk go.
var _ = Describe("Volume handover", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// newMachine creates a Machine of class small, without interfaces, that
	// boots from an emptyDisk and has the volume data naming the Volume
	// volume.
	newMachine := func(name, volume string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef:     computev1alpha1.LocalObjectReference{Name: "small"},
				MachinePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenPool}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "boot", EmptyDisk: &computev1alpha1.EmptyDiskSource{Size: resource.NewQuantity(1<<30, resource.BinarySI)}},
					{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: volume}},
				},
			},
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

	// holders returns the Machine UIDs of the machines, on every fake host,
	// that have vol's disk plugged: a volume whose connection is vol's.
	holders := func(vol *storagev1alpha1.Volume) ([]string, error) {
		var uids []string
		for _, h := range hosts {
			resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
			if err != nil {
				return nil, err
			}
			for _, machine := range resp.GetMachines() {
				for _, v := range machine.GetVolumes() {
					if v.GetDevice().GetConnection().GetHandle() == string(vol.UID) {
						uids = append(uids, machine.GetRef().GetMachineId())
					}
				}
			}
		}
		slices.Sort(uids)
		return uids, nil
	}

	// watch checks invariant at every poll, every 20ms, until the spec ends,
	// and returns a func that reports the first violation, if any.
	watch := func(invariant func() error) func() error {
		var (
			mu    sync.Mutex
			first error
		)
		wctx, cancel := context.WithCancel(ctx)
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

	// singleWriter is the invariant: at most one machine has vol's disk plugged.
	singleWriter := func(vol *storagev1alpha1.Volume) func() error {
		return func() error {
			uids, err := holders(vol)
			if err != nil {
				return nil // a failed poll proves nothing either way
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
		Eventually(pool.Get).WithArguments(ctx, key(m.Name+".e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(central.Get).WithArguments(ctx, key(m.Name+".e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
	}

	// cleanup releases the Machines and deletes the Volume, leaving the hosts,
	// the pool's capacity and the backend as the golden path expects them.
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
		violation := watch(singleWriter(vol))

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

	It("hands a Volume over only once the deleted holder's host has deleted its machine", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "handed")
		a := newMachine("a", vol.Name)
		expectRunning(a)
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Eventually(holders).WithArguments(vol).Should(Equal([]string{string(a.UID)}))
		b := newMachine("b", vol.Name)
		expectInUse(b)

		hostA := hostOf(a)
		// bReady reports whether b's attachment is Ready in central.
		bReady := func() bool {
			va := &runtimev1alpha1.VolumeAttachment{}
			return central.Get(ctx, key("b.e1.data"), va) == nil && va.Status.Phase == runtimev1alpha1.GrantPhaseReady
		}
		violation := watch(func() error {
			if err := singleWriter(vol)(); err != nil {
				return err
			}
			if bReady() && plugged(hostA, a) != nil {
				return fmt.Errorf("b's attachment is Ready while a's machine still exists on %s", hostA.name)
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
		Expect(central.Delete(ctx, a)).To(Succeed())
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "a.e1"}},
			&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "a.e1.data"}},
		} {
			Expect(central.Delete(ctx, obj)).To(Succeed())
		}
		Consistently(func(g Gomega) {
			g.Expect(bReady()).To(BeFalse(), "b's attachment is Ready while a's host has not deleted a's machine")
			g.Expect(plugged(hostA, a)).To(ContainElement("data"))
			held := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("a.e1.data"), held)).To(Succeed(), "a's attachment is held")
			g.Expect(held.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerBroker))
		}).WithTimeout(10 * time.Second).Should(Succeed())
		Expect(storage.Backend.AttachmentIDs()).To(HaveLen(1), "only a's attachment is published")

		By("starting the first Machine's computelet again")
		hostA.returnToService()
		restarted = true

		expectRunning(b)
		Eventually(holders).WithArguments(vol).Should(Equal([]string{string(b.UID)}))
		Expect(plugged(hostA, a)).To(BeNil(), "a's machine is deleted")
		Expect(violation()).NotTo(HaveOccurred())

		cleanup(vol, a, b)
		Expect(violation()).NotTo(HaveOccurred())
	})
})
