// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// recoveryTimeout bounds a recovery: a Lease running out, a grace period,
// fencing, advancing, and the next epoch booting.
const recoveryTimeout = 90 * time.Second

// goldenOnly selects the golden cell.
var goldenOnly = &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenName}}

// recoveryMachine creates the Machine name of class in namespace, on the
// cells selector selects, with the interface eth0, an emptyDisk boot volume
// and the volume data naming vol.
func recoveryMachine(namespace, name, class string, vol *storagev1alpha1.Volume, selector *metav1.LabelSelector) *computev1alpha1.Machine {
	return recoveryMachineOn(namespace, name, class, "evpn", vol, selector)
}

// recoveryMachineOn is recoveryMachine with its interface of the
// NetworkAttachmentClass netClass.
func recoveryMachineOn(namespace, name, class, netClass string, vol *storagev1alpha1.Volume, selector *metav1.LabelSelector) *computev1alpha1.Machine {
	return createMachineOn(namespace, name, class, netClass, selector,
		computev1alpha1.MachineVolume{Name: "boot", EmptyDisk: &computev1alpha1.EmptyDiskSource{Size: resource.NewQuantity(1<<30, resource.BinarySI)}},
		computev1alpha1.MachineVolume{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}})
}

// liveMachine is recoveryMachine without the emptyDisk boot volume: an
// EmptyDisk is local to its host, so a Machine with one never migrates live
// (migration spec §2a). The live-migration specs use it.
func liveMachine(namespace, name, class string, vol *storagev1alpha1.Volume, selector *metav1.LabelSelector) *computev1alpha1.Machine {
	return createMachine(namespace, name, class, selector,
		computev1alpha1.MachineVolume{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}})
}

// createMachine creates the Machine name of class in namespace, on the cells
// selector selects, with the interface eth0 and volumes.
func createMachine(namespace, name, class string, selector *metav1.LabelSelector, volumes ...computev1alpha1.MachineVolume) *computev1alpha1.Machine {
	return createMachineOn(namespace, name, class, "evpn", selector, volumes...)
}

// createMachineOn is createMachine with its interface of the
// NetworkAttachmentClass netClass.
func createMachineOn(namespace, name, class, netClass string, selector *metav1.LabelSelector, volumes ...computev1alpha1.MachineVolume) *computev1alpha1.Machine {
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
			CellSelector:    selector,
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: netClass}}},
			Volumes:         volumes,
		},
	}
	Expect(central.Create(context.Background(), m)).To(Succeed())
	return m
}

// waitRunning waits until m runs on a host at epoch, and returns it as read.
// The Machine's state and host are projected from its current epoch's
// instance by another writer than the one that advances its epoch, so for a
// moment after an advance they still show the epoch before: the instance of
// epoch must show the same state and host.
func waitRunning(m *computev1alpha1.Machine, epoch int64) *computev1alpha1.Machine {
	got := &computev1alpha1.Machine{}
	Eventually(func(g Gomega) {
		g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
		g.Expect(got.Status.Epoch).To(Equal(epoch))
		g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
		g.Expect(got.Status.Host).NotTo(BeEmpty())
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(central.Get(context.Background(), client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, epoch)}, inst)).To(Succeed())
		g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning))
		g.Expect(inst.Status.Host).To(Equal(got.Status.Host))
	}).WithTimeout(recoveryTimeout).Should(Succeed())
	return got
}

// hostNamed returns the fake host name among hs.
func hostNamed(hs []*fakeHost, name string) *fakeHost {
	for _, h := range hs {
		if h.name == name {
			return h
		}
	}
	Fail("no fake host " + name)
	return nil
}

// machineOn reports whether h has a machine of m.
func machineOn(g Gomega, h *fakeHost, m *computev1alpha1.Machine) bool {
	resp, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	g.Expect(err).NotTo(HaveOccurred())
	return slices.ContainsFunc(resp.GetMachines(), func(machine *machinev1alpha1.Machine) bool {
		return machine.GetRef().GetMachineId() == string(m.UID)
	})
}

// usableHolders returns "<host>/<machine id>" for every machine, across hs,
// that has vol's disk plugged with an attachment the fake backend still lets
// act: published, and neither superseded nor fenced. A fenced zombie keeps
// its disk plugged (there is no power fencing) but holds nothing usable.
// A disk is the block device a host's VolumePlugin staged vol on (see stagings).
func usableHolders(vol *storagev1alpha1.Volume, hs []*fakeHost) ([]string, error) {
	var holders []string
	for _, h := range hs {
		resp, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
		if err != nil {
			return nil, err
		}
		for _, machine := range resp.GetMachines() {
			for _, v := range machine.GetVolumes() {
				if attachment, ok := diskAttachment(h, v.GetDevice(), vol); ok && storage.Backend.Usable(attachment) {
					holders = append(holders, h.name+"/"+machine.GetRef().GetMachineId())
				}
			}
		}
	}
	slices.Sort(holders)
	return holders, nil
}

// diskAttachment returns the attachment id through which dev, a disk of a
// machine on h, reaches vol, and whether it does: as
// the block device h's VolumePlugin staged vol on.
func diskAttachment(h *fakeHost, dev *corev1alpha1.VolumeDevice, vol *storagev1alpha1.Volume) (string, bool) {
	attachment, ok := strings.CutPrefix(dev.GetBlockPath(), "/dev/fake/")
	if !ok {
		return "", false
	}
	return attachment, h.stagings.volume(attachment) == string(vol.UID)
}

// atMostOneHolder checks, every 20ms until the spec ends, that no two
// machines on the hosts hs returns hold a usable claim on vol's disk, and
// returns a func that reports the first violation, if any.
func atMostOneHolder(vol *storagev1alpha1.Volume, hs func() []*fakeHost) func() error {
	var (
		mu    sync.Mutex
		first error
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			holders, err := usableHolders(vol, hs())
			if err != nil || len(holders) <= 1 {
				continue // a failed poll proves nothing either way
			}
			mu.Lock()
			if first == nil {
				first = fmt.Errorf("machines %v hold Volume %s at once", holders, vol.Name)
			}
			mu.Unlock()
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

// releaseMachine deletes m and, as central's garbage collector would (envtest
// runs none), its instances, grants and Fences of every epoch up to epoch,
// then waits until its last instance's copy is gone from poolClient's
// cluster, its grants are gone from central, and no host runs it.
func releaseMachine(m *computev1alpha1.Machine, epoch int64, poolClient client.Client, hs []*fakeHost) {
	ctx := context.Background()
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: m.Namespace, Name: name} }
	Expect(client.IgnoreNotFound(central.Delete(ctx, m))).To(Succeed())
	for e := int64(1); e <= epoch; e++ {
		at := fmt.Sprintf("%s.e%d", m.Name, e)
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: at}},
			&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: at + ".eth0"}},
			&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: at + ".data"}},
			&runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: at}},
		} {
			Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
		}
	}
	last := fmt.Sprintf("%s.e%d", m.Name, epoch)
	Eventually(poolClient.Get).WithArguments(ctx, key(last), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
	for e := int64(1); e <= epoch; e++ {
		Eventually(central.Get).WithArguments(ctx, key(fmt.Sprintf("%s.e%d.data", m.Name, e)), &runtimev1alpha1.VolumeAttachment{}).
			Should(Satisfy(apierrors.IsNotFound))
	}
	Eventually(func(g Gomega) {
		for _, h := range hs {
			g.Expect(machineOn(g, h, m)).To(BeFalse(), h.name)
		}
	}).Should(Succeed())
}

// deleteVolume deletes vol and waits until its backend no longer has it.
func deleteVolume(vol *storagev1alpha1.Volume) {
	ctx := context.Background()
	Expect(central.Delete(ctx, vol)).To(Succeed())
	Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).Should(Satisfy(apierrors.IsNotFound))
}

// expectFenced checks that the Fence name is Complete, for reason, every
// enforcer it names having reported Enforced, and that it fences exactly
// hostAddresses: a lost host's storage addresses, and none for a Fence of a
// live host (Manual, Migration).
func expectFenced(namespace, name string, reason runtimev1alpha1.FenceReason, hostAddresses []string, enforcers ...string) {
	f := &runtimev1alpha1.Fence{}
	Expect(central.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, f)).To(Succeed())
	Expect(f.Spec.Reason).To(Equal(reason))
	if len(hostAddresses) == 0 {
		Expect(f.Spec.HostAddresses).To(BeEmpty(), "a Fence of a live host fences none of its addresses")
	} else {
		Expect(f.Spec.HostAddresses).To(Equal(hostAddresses), "a lost host is fenced at its storage addresses")
	}
	Expect(f.Spec.Enforcers).To(ConsistOf(enforcers))
	Expect(lifecycle.Complete(f)).To(BeTrue())
	missing, failed := lifecycle.Unenforced(f)
	Expect(missing).To(BeEmpty())
	Expect(failed).To(BeEmpty())
}

var _ = Describe("recovery", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "recovery-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("moves a Machine whose host is lost to the cell's other host, at the Volume's next epoch", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "rec", "small", vol, goldenOnly), 1)
		first := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("rec.e1.data"), first)).To(Succeed())
		expectRoute(m, 1)
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		lostHost := hostNamed(hosts, m.Status.Host)
		fencedRoute := fencedRouteMonitor(m, 1)
		DeferCleanup(func() { _ = fencedRoute() })

		By("stopping the computelet of the Machine's host")
		lostHost.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				lostHost.returnToService()
			}
		})

		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name), "a Lost host gets nothing")
		lost := &runtimev1alpha1.Host{}
		Expect(lostHost.client.Get(ctx, client.ObjectKey{Name: lostHost.name}, lost)).To(Succeed())
		Expect(lost.Status.LostAt).NotTo(BeNil(), "the cell records when it declared the host Lost, for its quarantine")
		expectFenced(ns.Name, "rec.e1", runtimev1alpha1.FenceReasonHostLost, lostHost.storageAddresses, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(storage.Backend.FencedHostAddresses(string(vol.UID))).To(Equal(lostHost.storageAddresses), "the volume backend got the lost host's addresses")
		Expect(network.Fenced()).To(ContainElement(SatisfyAll(
			HaveField("Subject.MachineId", string(m.UID)), HaveField("Subject.Interface", "eth0"),
			HaveField("UpToEpoch", int64(1)), HaveField("Reason", string(runtimev1alpha1.FenceReasonHostLost)),
			HaveField("HostAddresses", lostHost.storageAddresses),
		)), "the network backend fenced the lost epoch's interface, at the lost host's addresses")
		expectRoute(m, 2)
		Expect(fencedRoute()).To(Succeed())
		second := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("rec.e2.data"), second)).To(Succeed())
		Expect(second.Spec.Epoch).To(Equal(first.Spec.Epoch+1), "the next holder takes the Volume's next epoch, above the fence")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("rec.e2"), inst)).To(Succeed())
		Expect(inst.Spec.PreviousCellRef.Name).To(Equal(goldenName))
		Expect(inst.Spec.CellRef.Name).To(Equal(goldenName), "host loss stays in the cell")

		By("releasing epoch 1's Volume lock through the fence")
		Eventually(central.Get).WithArguments(ctx, key("rec.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(storage.Backend.AttachmentIDs).Should(Equal([]string{string(second.UID)}))
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRecovered))
		}).Should(Succeed())

		By("starting the lost host's computelet again, which cleans up its epoch-1 machine")
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeTrue()) }).Should(Succeed(), "the zombie still runs while its computelet is away")
		lostHost.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).Should(Succeed())
		Eventually(golden.Get).WithArguments(ctx, key("rec.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("leaves a Machine whose class says Manual waiting for the operator, and recovers it on the annotation", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "manual"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Policy: computev1alpha1.RecoveryPolicyManual},
			},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "man", "manual", vol, goldenOnly), 1)
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		lostHost := hostNamed(hosts, m.Status.Host)

		By("stopping the computelet of the Machine's host")
		lostHost.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				lostHost.returnToService()
			}
		})
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
			err := central.Get(ctx, key("man.e1"), &runtimev1alpha1.Fence{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Manual policy fences nothing on its own: %v", err)
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("annotating the Machine as an operator")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name))
		expectFenced(ns.Name, "man.e1", runtimev1alpha1.FenceReasonManual, lostHost.storageAddresses, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(storage.Backend.FencedHostAddresses(string(vol.UID))).To(Equal(lostHost.storageAddresses), "the operator's recovery cuts off the lost host at the storage")
		Expect(network.FencedHostAddresses(m.UID, "eth0")).To(Equal(lostHost.storageAddresses), "and at the network")

		lostHost.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	// terminate makes m's machine on h TERMINATED, as a VM that died.
	terminate := func(h *fakeHost, m *computev1alpha1.Machine) {
		resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
		Expect(err).NotTo(HaveOccurred())
		for _, machine := range resp.GetMachines() {
			if machine.GetRef().GetMachineId() == string(m.UID) {
				Expect(h.rt.SetTerminated(machine.GetRef().GetId(), true)).To(BeTrue())
				return
			}
		}
		Fail("no machine of " + m.Name + " on " + h.name)
	}
	recoveryReason := func(g Gomega, m *computev1alpha1.Machine) string {
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)
		g.Expect(c).NotTo(BeNil())
		return c.Reason
	}

	It("recovers a Machine whose VM terminated at its next epoch, fenced without its live host's addresses", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "dead", "small", vol, goldenOnly), 1)
		expectRoute(m, 1)
		fencedRoute := fencedRouteMonitor(m, 1)
		DeferCleanup(func() { _ = fencedRoute() })
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		deadHost := hostNamed(hosts, m.Status.Host)

		By("the Machine's VM dying on its host, which stays alive")
		terminate(deadHost, m)

		// The Fence's reason is the request's, as the broker reflected it: the
		// central instance of epoch 1 is pruned at once after the advance.
		m = waitRunning(m, 2)
		expectFenced(ns.Name, "dead.e1", runtimev1alpha1.FenceReasonTerminated, nil, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		expectRoute(m, 2)
		Expect(fencedRoute()).To(Succeed())
		Expect(storage.Backend.FencedHostAddresses(string(vol.UID))).To(BeEmpty(), "a live host's addresses are never fenced")
		Eventually(recoveryReason).WithArguments(m).Should(Equal(computev1alpha1.ReasonRecovered))
		Eventually(func(g Gomega) {
			resp, err := deadHost.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
			g.Expect(err).NotTo(HaveOccurred())
			for _, machine := range resp.GetMachines() {
				g.Expect(machine.GetRef().GetMachineId() == string(m.UID) && machine.GetRef().GetEpoch() == 1).To(BeFalse())
			}
		}).Should(Succeed(), "the dead epoch's machine is deleted from its live host")
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("moves a Machine whose host rebinds its interface to its next epoch, fenced without the live host's addresses, on a new route", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "rebind", "small", vol, goldenOnly), 1)
		expectRoute(m, 1)
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		fencedRoute := fencedRouteMonitor(m, 1)
		DeferCleanup(func() { _ = fencedRoute() })
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, key("rebind.e1.eth0"), grant)).To(Succeed())
		host := hostNamed(hosts, m.Status.Host)

		By("the host answering another binding for the interface's attachment")
		Expect(host.network.Rebind(string(grant.UID), []byte("rebound"))).To(BeTrue())

		m = waitRunning(m, 2)
		expectFenced(ns.Name, "rebind.e1", runtimev1alpha1.FenceReasonBindingChanged, nil, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(network.Fenced()).To(ContainElement(SatisfyAll(
			HaveField("Subject.MachineId", string(m.UID)), HaveField("Subject.Interface", "eth0"),
			HaveField("UpToEpoch", int64(1)), HaveField("Reason", string(runtimev1alpha1.FenceReasonBindingChanged)),
			HaveField("HostAddresses", BeEmpty()),
		)), "the network backend fenced the rebound epoch's interface, at no address: its host is alive")
		expectRoute(m, 2)
		route, _ := routeOf(m)
		Expect(route.Binding).NotTo(Equal("rebound"), "the new epoch is committed on its own binding")
		Expect(fencedRoute()).To(Succeed())
		Eventually(recoveryReason).WithArguments(m).Should(Equal(computev1alpha1.ReasonRecovered))
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("fences a Machine whose VM terminated and holds it under Wait, until the operator recovers it", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "careful-golden"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Policy: computev1alpha1.RecoveryPolicyWait},
			},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "held", "careful-golden", vol, goldenOnly), 1)
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })

		terminate(hostNamed(hosts, m.Status.Host), m)
		Eventually(recoveryReason).WithArguments(m).WithTimeout(recoveryTimeout).Should(Equal(computev1alpha1.ReasonAwaitingOperator))
		expectFenced(ns.Name, "held.e1", runtimev1alpha1.FenceReasonTerminated, nil, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Consistently(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)), "Wait holds the fenced epoch")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("annotating the Machine as an operator")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		m = waitRunning(m, 2)
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("moves a Machine whose VM terminated as a migration races its recovery, whichever wins", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "race", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, func() []*fakeHost { return hosts })
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })

		By("the VM dying, and a migration asked for as central sees it, within the terminated grace")
		terminate(hostNamed(hosts, m.Status.Host), m)
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("race.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateTerminated))
		}).Should(Succeed())
		annotateMigrate(m, 1, nil)

		m = waitRunning(m, 2)
		f := &runtimev1alpha1.Fence{}
		Expect(central.Get(ctx, key("race.e1"), f)).To(Succeed())
		Expect(f.Spec.Reason).To(BeElementOf(runtimev1alpha1.FenceReasonMigration, runtimev1alpha1.FenceReasonTerminated),
			"an offline migration of the dead VM, or its recovery")
		got := &computev1alpha1.Machine{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		if st := got.Status.Migration; st != nil {
			Expect(st.LiveAttempts).To(BeZero(), "a dead VM never migrates live")
		}
		Expect(violation()).NotTo(HaveOccurred())
	})

	// B7.4b.14 Step 4 (cell allocation and fencing design §4.21; §7 #26 in
	// its envtest form): a Host deleted and recreated while the cell
	// controller manager is down shows the hostwatch only a new UID. A copy
	// bound to the old incarnation is a lost incarnation all the same; the
	// new incarnation and its Lease are left alone.
	It("recovers a Machine whose Host was recreated while the controller manager was down, and leaves the new incarnation alone", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "inc", "small", vol, goldenOnly), 1)
		h := hostNamed(hosts, m.Status.Host)
		// The old incarnation's attachments of epoch 1: kept, as its VM, by
		// the new one (foreign), and removed by the operator below.
		epoch1 := h.network.AttachmentIDs()
		old := &runtimev1alpha1.Host{}
		Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, old)).To(Succeed())

		By("stopping the cell controller manager")
		goldenControllerManager.Stop()
		running := false
		DeferCleanup(func() {
			if !running {
				startGoldenControllerManager()
			}
		})

		By("deleting the Host: its computelet registers a new incarnation, Ready, renewing its Lease")
		Expect(golden.Delete(ctx, old)).To(Succeed())
		cur := &runtimev1alpha1.Host{}
		Eventually(func(g Gomega) {
			g.Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, cur)).To(Succeed())
			g.Expect(cur.UID).NotTo(Equal(old.UID))
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			lease := &coordinationv1.Lease{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)).To(Succeed())
			g.Expect(hostlease.Of(cur.UID, lease)).NotTo(BeNil(), "the Lease names the new incarnation")
		}).Should(Succeed())
		copyRecovery := func(g Gomega) *metav1.Condition {
			c := &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, key("inc.e1"), c)).To(Succeed())
			return meta.FindStatusCondition(c.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
		}
		Consistently(func(g Gomega) {
			c := copyRecovery(g)
			g.Expect(c == nil || c.Reason != runtimev1alpha1.ReasonHostLost).To(BeTrue(), "nothing declares the loss while the controller manager is down")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("starting the cell controller manager: the old incarnation's copy asks for recovery at once")
		startGoldenControllerManager()
		running = true
		// The cell reports the controller manager ready again, as the
		// specs after this one expect.
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionRecoveryControllerReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(time.Minute).Should(Succeed())
		m = waitRunning(m, 2)
		f := &runtimev1alpha1.Fence{}
		Expect(central.Get(ctx, key("inc.e1"), f)).To(Succeed())
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))

		By("the new incarnation: neither Lost nor replaced, its Lease untouched, the new epoch not asked to recover")
		Consistently(func(g Gomega) {
			now := &runtimev1alpha1.Host{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, now)).To(Succeed())
			g.Expect(now.UID).To(Equal(cur.UID))
			g.Expect(meta.IsStatusConditionTrue(now.Status.Conditions, runtimev1alpha1.ConditionLost)).To(BeFalse())
			lease := &coordinationv1.Lease{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)).To(Succeed())
			g.Expect(hostlease.Of(cur.UID, lease)).NotTo(BeNil())
			second := &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, key("inc.e2"), second)).To(Succeed())
			g.Expect(meta.FindStatusCondition(second.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)).To(BeNil())
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("an operator removing the old incarnation's VM, which the new one keeps as foreign")
		resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
		Expect(err).NotTo(HaveOccurred())
		for _, vm := range resp.GetMachines() {
			if vm.GetRef().GetMachineId() == string(m.UID) && vm.GetRef().GetEpoch() == 1 {
				_, err := h.machines.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: vm.GetRef()})
				Expect(err).NotTo(HaveOccurred())
			}
		}
		for _, id := range epoch1 {
			_, err := h.network.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: id})
			Expect(err).NotTo(HaveOccurred())
		}
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})
})

// fencedRouteMonitor watches, until the returned func is called, that the
// network backend never prefers, for any interface of m, the route of a
// grant of m at grantEpochs (fenceEpoch alone when none are given) once the
// Fence of fenceEpoch is Complete: a fenced epoch's route never stays
// preferred, a burned target's above it included. The grants are read as
// they come and go; a read that keeps failing for longer than
// persistentErrors, other than NotFound, is a violation too. The func
// returns the first violation.
func fencedRouteMonitor(m *computev1alpha1.Machine, fenceEpoch int64, grantEpochs ...int64) func() error {
	const persistentErrors = 5 * time.Second
	ctx := context.Background()
	if len(grantEpochs) == 0 {
		grantEpochs = []int64{fenceEpoch}
	}
	fenceKey := client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, fenceEpoch)}
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		defer GinkgoRecover()
		fenced := map[string]bool{} // the UIDs of the fenced epochs' grants seen
		var failingSince time.Time
		failed := func(err error) bool {
			if err == nil || apierrors.IsNotFound(err) {
				return false
			}
			if failingSince.IsZero() {
				failingSince = time.Now()
			}
			return time.Since(failingSince) > persistentErrors
		}
		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-time.After(100 * time.Millisecond):
			}
			var lastErr error
			for _, epoch := range grantEpochs {
				for _, iface := range m.Spec.Interfaces {
					na := &runtimev1alpha1.NetworkAttachment{}
					err := central.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d.%s", m.Name, epoch, iface.Name)}, na)
					if err == nil {
						fenced[string(na.UID)] = true
					} else if !apierrors.IsNotFound(err) {
						lastErr = err
					}
				}
			}
			f := &runtimev1alpha1.Fence{}
			if err := central.Get(ctx, fenceKey, f); err != nil && !apierrors.IsNotFound(err) {
				lastErr = err
			} else if err == nil && lifecycle.Complete(f) {
				for _, iface := range m.Spec.Interfaces {
					route, ok := network.Backend.Preferred(&corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: iface.Name})
					if ok && fenced[route.AttachmentID] {
						done <- fmt.Errorf("the route of a grant of %s on %s stays preferred after the Fence %s is Complete", m.Name, iface.Name, f.Name)
						return
					}
				}
			}
			if failed(lastErr) {
				done <- fmt.Errorf("reading the fenced grants of %s keeps failing: %w", m.Name, lastErr)
				return
			}
			if lastErr == nil {
				failingSince = time.Time{}
			}
		}
	}()
	var once sync.Once
	var err error
	return func() error {
		once.Do(func() {
			close(stop)
			err = <-done
		})
		return err
	}
}
