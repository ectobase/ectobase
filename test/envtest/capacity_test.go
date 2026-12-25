// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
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
	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A host that cannot fit a machine answers CreateMachine INSUFFICIENT_CAPACITY
// (terminated-recovery spec §3): its computelet gives the copy back, and the
// host scheduler binds it to another host of the cell, at the same epoch.
var _ = Describe("a host without room", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "capacity-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("rejects a machine it cannot create, which then runs on the cell's other host at the same epoch", func() {
		// Every golden host refuses the first create of the Machine, whichever
		// host the scheduler picks first; later creates go through.
		var (
			mu       sync.Mutex
			uid      string
			refused  string
			refusals int
		)
		for _, h := range hosts {
			h.rt.SetCreateHook(func(ref *machinev1alpha1.MachineRef) error {
				mu.Lock()
				defer mu.Unlock()
				if uid == "" || ref.GetMachineId() != uid || refused != "" {
					return nil
				}
				refused, refusals = h.name, refusals+1
				return eristatus.InsufficientCapacity("the scratch filesystem of %s is full", h.name)
			})
			DeferCleanup(h.rt.SetCreateHook, nilCreateHook)
		}
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		var m *computev1alpha1.Machine
		func() {
			mu.Lock() // no host creates it before its uid is known
			defer mu.Unlock()
			m = liveMachine(ns.Name, "full", "small", vol, goldenOnly)
			uid = string(m.UID)
		}()

		m = waitRunning(m, 1)
		mu.Lock()
		rejecting, n := refused, refusals
		mu.Unlock()
		Expect(rejecting).NotTo(BeEmpty(), "a host refused the first create")
		Expect(m.Status.Host).NotTo(Equal(rejecting), "the copy runs on another host")
		Expect(n).To(Equal(1))
		Eventually(func(g Gomega) { g.Expect(machineOn(g, hostNamed(hosts, rejecting), m)).To(BeFalse()) }).Should(Succeed())
		copied := &runtimev1alpha1.MachineInstance{}
		Expect(golden.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "full.e1"}, copied)).To(Succeed())
		Expect(copied.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationRejectedHosts, rejecting))

		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
	})

	It("tells the operator once every host rejected a machine, and runs it at the epoch the recover annotation moves it to", func() {
		var (
			mu  sync.Mutex
			uid string
		)
		for _, h := range hosts {
			h.rt.SetCreateHook(func(ref *machinev1alpha1.MachineRef) error {
				mu.Lock()
				defer mu.Unlock()
				if ref.GetMachineId() != uid || ref.GetEpoch() != 1 {
					return nil
				}
				return eristatus.InsufficientCapacity("no room on %s", h.name)
			})
			DeferCleanup(h.rt.SetCreateHook, nilCreateHook)
		}
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		var m *computev1alpha1.Machine
		func() {
			mu.Lock() // no host creates it before its uid is known
			defer mu.Unlock()
			m = liveMachine(ns.Name, "nofit", "small", vol, goldenOnly)
			uid = string(m.UID)
		}()

		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("host-1, host-2 rejected it"))
			g.Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
		}).WithTimeout(recoveryTimeout).Should(Succeed())

		By("the operator moving it to a new epoch, whose new ids every host takes")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
			g.Expect(central.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		m = waitRunning(m, 2)

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})
})

// nilCreateHook lets every create through.
var nilCreateHook func(*machinev1alpha1.MachineRef) error

// The contended specs of the cell allocation and fencing design that need
// a computelet and central (§7 #6, #9; B7.4c.3), in the golden cell.
var _ = Describe("contended capacity in the golden cell", func() {
	ctx := context.Background()
	var (
		ns    *corev1.Namespace
		admin client.WithWatch
	)
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "contended-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		var err error
		admin, err = client.NewWithWatch(goldenEnv.AdminConfig(), client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
	})
	// noMachines waits until no golden host runs a machine.
	noMachines := func() {
		Eventually(func(g Gomega) {
			for _, h := range hosts {
				resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(resp.GetMachines()).To(BeEmpty(), "%s runs no machine", h.name)
			}
		}).WithTimeout(recoveryTimeout).Should(Succeed())
	}
	short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond}

	// §7 #6: the leader crashes right after its bind of a, before the
	// confirmation; the new leader confirms the entry (Bound), there is one
	// entry of a, capacity is never released, and the computelet activates
	// a.
	It("confirms the binding of a scheduler that crashed before confirming it, and the computelet activates it (§7 #6)", func() {
		expectPlaceable()
		mon := monitorAllocations(admin)

		By("the golden scheduler hands the cell to L1, which crashes after its first bind, with L2 standing by")
		before := electionHolder(ctx, golden)
		goldenScheduler.Stop()
		restarted := false
		DeferCleanup(func() {
			if !restarted {
				startGoldenScheduler()
			}
		})
		crashing := short
		crashing.KeepLeadOnStop, crashing.CrashAfter = true, hostscheduler.StepBind
		l1 := testenv.RunCellScheduler(goldenEnv, scheme, crashing)
		DeferCleanup(l1.Stop)
		Eventually(func() string { return electionHolder(ctx, golden) }).ShouldNot(BeElementOf(before, ""), "L1 leads")
		l2 := testenv.RunCellScheduler(goldenEnv, scheme, short)
		DeferCleanup(l2.Stop)

		m := createMachine(ns.Name, "crash", "small", goldenOnly)
		DeferCleanup(func() { releaseMachine(m, 1, golden, hosts) })
		Eventually(l1.Exited()).WithTimeout(recoveryTimeout).Should(BeClosed())
		Expect(l1.Killed()).To(BeTrue(), "L1 crashed after its bind")
		key := client.ObjectKey{Namespace: ns.Name, Name: "crash.e1"}
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(admin.Get(ctx, key, inst)).To(Succeed())
		Expect(inst.Spec.HostRef).NotTo(BeNil(), "L1's bind committed")
		host := inst.Spec.HostRef.Name

		By("L2 confirms the entry, and the computelet activates the copy")
		entriesOf := func(g Gomega) []runtimev1alpha1.AllocationEntry {
			list := &runtimev1alpha1.HostAllocationList{}
			g.Expect(admin.List(ctx, list)).To(Succeed())
			var out []runtimev1alpha1.AllocationEntry
			for _, rec := range list.Items {
				for _, e := range rec.Spec.Entries {
					if e.InstanceUID == inst.UID {
						g.Expect(rec.Name).To(Equal(host), "the entry is on its host's record")
						out = append(out, e)
					}
				}
			}
			return out
		}
		Eventually(func(g Gomega) {
			g.Expect(entriesOf(g)).To(ConsistOf(HaveField("State", runtimev1alpha1.AllocationBound)), "one entry, confirmed")
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		got := waitRunning(m, 1)
		Expect(got.Status.Host).To(Equal(host))
		Expect(entriesOf(Default)).To(HaveLen(1))
		mon.expectHeld()

		l2.Stop()
		startGoldenScheduler()
		restarted = true
	})

	// One host is full and the other one takes nothing: no cell has room for a second
	// Machine. The Machine itself says so, and no longer once it has a place.
	It("says on the Machine that no cell has room for it, and what its hosts are up to", func() {
		expectPlaceable()
		noMachines()
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "whole-host"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		first := createMachine(ns.Name, "first", class.Name, goldenOnly)
		DeferCleanup(func() { releaseMachine(first, 1, golden, hosts) })
		on := waitRunning(first, 1).Status.Host
		other := hosts[0]
		if other.name == on {
			other = hosts[1]
		}
		setDrain(other, true)
		DeferCleanup(func() { undrain(other) })
		Eventually(func(g Gomega) {
			cc := goldenCell(g)
			g.Expect(cc.Status.Health.Hosts.Schedulable).To(BeEquivalentTo(1))
			g.Expect(cc.Status.Classes).To(ContainElement(And(HaveField("Name", class.Name), HaveField("Allocatable", int64(0)))))
		}).Should(Succeed(), "central knows that the cell is full")

		second := createMachine(ns.Name, "second", class.Name, goldenOnly)
		DeferCleanup(func() { releaseMachine(second, 1, golden, hosts) })
		noRoom := func(g Gomega) *metav1.Condition {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(second), got)).To(Succeed())
			return meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionHostScheduled)
		}
		Eventually(noRoom).Should(And(Not(BeNil()),
			HaveField("Status", metav1.ConditionFalse),
			HaveField("Reason", runtimev1alpha1.ReasonUnschedulable),
			HaveField("Message", And(ContainSubstring("no cell fits, of "), ContainSubstring("1 without capacity; 1 of 2 hosts schedulable, 1 draining")))))

		setDrain(other, false)
		Expect(waitRunning(second, 1).Status.Host).To(Equal(other.name))
		Eventually(noRoom).Should(BeNil(), "it has a place")
	})

	// §7 #9: the fake runtime checks no capacity (like Cloud Hypervisor,
	// §5): three Machines of a class that fills a host, on two hosts. Two
	// are created, one per host; the third is placed nowhere (NoFit in the
	// cell, or not handed to it); no fake runtime ever runs two of them.
	// An admin's bind without a reservation is refused (B-bind).
	It("never lets the runtime run two whole-host Machines on one host, and refuses an admin's bind without a reservation (§7 #9)", func() {
		expectPlaceable()
		noMachines()
		mon := monitorAllocations(admin)
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "whole"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })

		By("watching every fake runtime for a host running two machines")
		wctx, stop := context.WithCancel(ctx)
		var mu sync.Mutex
		most := map[string]int{}
		watched := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(watched)
			for wctx.Err() == nil {
				for _, h := range hosts {
					resp, err := h.machines.ListMachines(wctx, &machinev1alpha1.ListMachinesRequest{})
					if err != nil {
						continue
					}
					mu.Lock()
					most[h.name] = max(most[h.name], len(resp.GetMachines()))
					mu.Unlock()
				}
				select {
				case <-wctx.Done():
				case <-time.After(20 * time.Millisecond):
				}
			}
		}()
		DeferCleanup(func() { stop(); <-watched })

		var ms []*computev1alpha1.Machine
		for _, name := range []string{"w1", "w2", "w3"} {
			m := createMachine(ns.Name, name, "whole", goldenOnly)
			DeferCleanup(func() { releaseMachine(m, 1, golden, hosts) })
			ms = append(ms, m)
		}
		running := func(g Gomega) []string {
			var on []string
			for _, m := range ms {
				got := &computev1alpha1.Machine{}
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				if got.Status.State == computev1alpha1.MachineStateRunning {
					on = append(on, got.Status.Host)
				}
			}
			return on
		}
		Eventually(running).WithTimeout(recoveryTimeout).Should(ConsistOf(hosts[0].name, hosts[1].name), "two run, one per host")
		Consistently(running).WithTimeout(5*time.Second).Should(HaveLen(2), "the third runs nowhere")
		for _, m := range ms {
			inst := &runtimev1alpha1.MachineInstance{}
			err := admin.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: m.Name + ".e1"}, inst)
			if apierrors.IsNotFound(err) || inst.Spec.HostRef != nil {
				continue // not handed to the cell, or one of the two
			}
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				g.Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
				c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
			}).Should(Succeed(), "the third copy, in the cell, fits no host")
		}
		mu.Lock()
		for _, h := range hosts {
			Expect(most[h.name]).To(BeNumerically("<=", 1), "%s never ran two machines", h.name)
		}
		mu.Unlock()

		By("a cell admin's bind of an unreserved copy is refused")
		// A copy without a Machine of central's: the broker, which would
		// delete it, is stopped meanwhile.
		stopGoldenBroker()
		DeferCleanup(func() {
			startGoldenBroker()
			expectPlaceable()
		})
		stray := failoverInstance(ns.Name, "stray", goldenName)
		Expect(admin.Create(ctx, stray)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(admin.Delete(ctx, stray)) })
		ref, err := testenv.HostRef(ctx, admin, hosts[0].name)
		Expect(err).NotTo(HaveOccurred())
		// The scheduler may write the copy's status meanwhile: a conflict
		// is tried again on the copy as it is.
		Eventually(func(g Gomega) {
			cur := &runtimev1alpha1.MachineInstance{}
			g.Expect(admin.Get(ctx, client.ObjectKeyFromObject(stray), cur)).To(Succeed())
			g.Expect(cur.Spec.HostRef).To(BeNil())
			cur.Labels[runtimev1alpha1.LabelHost] = hosts[0].name
			cur.Spec.HostRef = &ref
			err = admin.Update(ctx, cur)
			g.Expect(apierrors.IsConflict(err)).To(BeFalse(), "%v", err)
		}).Should(Succeed())
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "B-bind: %v", err)
		Expect(err.Error()).To(ContainSubstring("no Reserved entry"))
		mon.expectHeld()
	})
})
