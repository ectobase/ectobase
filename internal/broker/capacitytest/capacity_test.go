// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package capacitytest_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("capacity reporter", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	resources := func(cpu, mem string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}
	}

	// capacity returns what central shows for class on the reported pool.
	capacity := func(class string) computev1alpha1.MachinePoolClassStatus {
		mp := &computev1alpha1.MachinePool{}
		if err := central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp); err != nil {
			return computev1alpha1.MachinePoolClassStatus{}
		}
		for _, c := range mp.Status.Classes {
			if c.Name == class {
				return c
			}
		}
		return computev1alpha1.MachinePoolClassStatus{}
	}
	report := func(class string, allocatable, allocated int64) computev1alpha1.MachinePoolClassStatus {
		return computev1alpha1.MachinePoolClassStatus{Name: class, Allocatable: allocatable, Allocated: allocated}
	}

	// setReady writes the host's Ready condition as its computelet would
	// (under a field manager of its own, so advertising plugins keeps it).
	setReady := func(host string, status metav1.ConditionStatus) {
		ready := metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(status).
			WithReason("Test").WithMessage("test").WithLastTransitionTime(metav1.Now())
		Expect(pool.Status().Apply(ctx, runtimeac.Host(host).WithStatus(runtimeac.HostStatus().WithConditions(ready)),
			client.FieldOwner("test-computelet-ready"), client.ForceOwnership)).To(Succeed())
	}

	newHost := func(cpu, mem string) string {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-h", Labels: map[string]string{runtimev1alpha1.LabelPool: reportedPool}},
			Spec:       runtimev1alpha1.HostSpec{Resources: resources(cpu, mem)},
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(pool.Delete, ctx, h)
		setReady(h.Name, metav1.ConditionTrue)
		return h.Name
	}

	// renewOnceFor writes the host's Lease as its computelet would, for
	// seconds, renewed ago before now by the computelet's clock.
	renewOnceFor := func(host string, ago time.Duration, seconds int32) {
		lease := coordinationv1ac.Lease(host, runtimev1alpha1.DefaultHostLeaseNamespace).
			WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, host)).
				WithLeaseDurationSeconds(seconds).
				WithRenewTime(metav1.NewMicroTime(time.Now().Add(-ago))))
		Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
	}
	// renewFor renews the host's Lease twice (renewOnceFor): the reporter
	// counts a host only once it saw a renewal happen
	// (liveness.Observer.Renewed), not by a renewTime it merely found.
	renewFor := func(host string, ago time.Duration, seconds int32) {
		renewOnceFor(host, ago, seconds)
		renewOnceFor(host, ago, seconds)
	}
	// renew renews the host's Lease now for 40 seconds, and clears its
	// allocation record as its computelet's inventory would: a host offers
	// room only through a cleared record (cell allocation and fencing design
	// §4.13).
	renew := func(host string) {
		renewFor(host, 0, 40)
		if pool.Get(ctx, client.ObjectKey{Name: host}, &runtimev1alpha1.Host{}) == nil {
			Expect(testenv.ReadyHost(ctx, pool, host)).To(Succeed())
		}
	}

	// newCopy creates an instance copy on the reported pool, of class with
	// the given resources, bound to host unless host is empty.
	newCopy := func(name, class string, res corev1.ResourceList, host string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: reportedPool}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: class, Resources: res},
				PoolRef:    &runtimev1alpha1.LocalObjectReference{Name: reportedPool},
			},
		}
		if host != "" {
			inst.Labels[runtimev1alpha1.LabelHost] = host
			inst.Spec.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: "host-uid"}
		}
		// Bound through a reservation: the record holds its room.
		Expect(testenv.CreateBound(ctx, pool, inst)).To(Succeed())
		return inst
	}

	BeforeEach(func() {
		// A cell has no Namespace objects (cell-apiserver spec §3.4): a namespace is a name.
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SimpleNameGenerator.GenerateName("capacity-")}}
	})

	It("reports what the live hosts offer per class, net of queued instances", func() {
		h := newHost("2", "2Gi")
		renew(h)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)),
			"a class no instance names yet is reported from its MachineClass")

		By("binding an instance to the host")
		bound := newCopy("bound", "small", resources("1", "1Gi"), h)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 1, 1)))

		By("queueing an unbound instance")
		queued := newCopy("queued", "small", resources("1", "1Gi"), "")
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 2)))

		By("writing nothing more while nothing changes")
		mp := &computev1alpha1.MachinePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
		Consistently(func() string {
			got := &computev1alpha1.MachinePool{}
			if err := central.Get(ctx, client.ObjectKey{Name: reportedPool}, got); err != nil {
				return ""
			}
			return got.ResourceVersion
		}).WithTimeout(2 * time.Second).Should(Equal(mp.ResourceVersion))

		By("deleting both instances")
		Expect(pool.Delete(ctx, bound)).To(Succeed())
		Expect(pool.Delete(ctx, queued)).To(Succeed())
		// Its entry goes with it, as the scheduler's record reconcile releases
		// it (this suite runs no scheduler).
		Expect(testenv.Release(ctx, pool, bound, h)).To(Succeed())
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)))

		By("renewing the host's Lease for a second only, and letting it lapse")
		renewFor(h, 0, 1)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 0)))
	})

	It("reports the live hosts' network profiles, deduplicated, without capacity", func() {
		h := newHost("2", "2Gi")
		other := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-h2", Labels: map[string]string{runtimev1alpha1.LabelPool: reportedPool}},
			Spec:       runtimev1alpha1.HostSpec{Resources: resources("2", "2Gi")},
		}
		Expect(pool.Create(ctx, other)).To(Succeed())
		DeferCleanup(pool.Delete, ctx, other)
		setReady(other.Name, metav1.ConditionTrue)
		advertise := func(host string, plugins ...*runtimeac.NetworkPluginApplyConfiguration) {
			status := runtimeac.HostStatus().WithNetworkPlugins(plugins...)
			Expect(pool.Status().Apply(ctx, runtimeac.Host(host).WithStatus(status), client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		}
		poolStatus := func(g Gomega) *computev1alpha1.MachinePool {
			mp := &computev1alpha1.MachinePool{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
			return mp
		}
		profiles := func(g Gomega) []computev1alpha1.MachinePoolNetworkProfile {
			return poolStatus(g).Status.NetworkProfiles
		}
		evpn := func(capacity int64) *runtimeac.NetworkPluginApplyConfiguration {
			return runtimeac.NetworkPlugin().WithName("evpn.test").WithDeviceKinds(runtimev1alpha1.DeviceKindTAP).WithCapacity(capacity)
		}
		advertise(h, evpn(4))
		advertise(other.Name, evpn(8)) // the same plugin set: capacity is left out
		renew(h)
		renew(other.Name)
		want := []computev1alpha1.MachinePoolNetworkProfile{{Plugins: []computev1alpha1.MachinePoolNetworkPlugin{
			{Name: "evpn.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"}},
		}}}
		Eventually(func(g Gomega) {
			g.Expect(profiles(g)).To(Equal(want), "two hosts with the same plugins make one profile")
			g.Expect(poolStatus(g).Status.Classes).To(ContainElement(report("small", 4, 0)), "both hosts are counted")
		}).Should(Succeed())

		By("writing nothing more while the report does not change")
		rv := poolStatus(Default).ResourceVersion
		advertise(h, evpn(2)) // a capacity change alone changes no profile
		Consistently(func(g Gomega) string { return poolStatus(g).ResourceVersion }).WithTimeout(2 * time.Second).Should(Equal(rv))

		By("the hosts dropping their plugins")
		advertise(h)
		advertise(other.Name)
		Eventually(func(g Gomega) { g.Expect(profiles(g)).To(BeEmpty()) }).Should(Succeed())
	})

	It("reports no room on a host that is not Ready", func() {
		h := newHost("2", "2Gi")
		renew(h)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)))

		By("its computelet reporting it not Ready, while its Lease stays live")
		setReady(h, metav1.ConditionFalse)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 0)))

		By("Ready again")
		setReady(h, metav1.ConditionTrue)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)))
	})

	It("reports a class only instance copies name, with their resources", func() {
		h := newHost("2", "2Gi")
		renew(h)
		newCopy("legacy", "retired", resources("2", "2Gi"), "")
		Eventually(capacity).WithArguments("retired").Should(Equal(report("retired", 0, 1)),
			"one fits, one is queued for it")
	})

	It("drops a class once nothing names it any more", func() {
		h := newHost("2", "2Gi")
		renew(h)
		obsolete := newCopy("obsolete", "obsolete", resources("2", "2Gi"), "")
		Eventually(capacity).WithArguments("obsolete").Should(Equal(report("obsolete", 0, 1)))

		Expect(pool.Delete(ctx, obsolete)).To(Succeed())
		Eventually(func(g Gomega) []string {
			mp := &computev1alpha1.MachinePool{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
			var names []string
			for _, c := range mp.Status.Classes {
				names = append(names, c.Name)
			}
			return names
		}).ShouldNot(ContainElement("obsolete"), "earlier specs leave other classes named")

		By("writing nothing more while nothing changes")
		mp := &computev1alpha1.MachinePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
		Consistently(func() string {
			got := &computev1alpha1.MachinePool{}
			if err := central.Get(ctx, client.ObjectKey{Name: reportedPool}, got); err != nil {
				return ""
			}
			return got.ResourceVersion
		}).WithTimeout(2 * time.Second).Should(Equal(mp.ResourceVersion))
	})

	It("drops a host's capacity when its Lease expires, with no event to say so", func() {
		h := newHost("2", "2Gi")
		// Renewed for 3 seconds, after which nothing writes the Lease or the
		// Host again.
		renewFor(h, 0, 3)
		Expect(testenv.ReadyHost(ctx, pool, h)).To(Succeed())
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)))
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 0)),
			"the reporter looks again when the Lease expires")
	})

	// B7.4b.12 Step 6 (cell allocation and fencing design §4.13): a host
	// offers what its record has room for, and nothing without a cleared
	// record of its incarnation, quarantined or behind the restore
	// barrier; what is allocated is still reported.
	It("reports the room of each host's record, and none on a host without a cleared one", func() {
		allocatable := func() int64 { return capacity("small").Allocatable }
		Eventually(allocatable).Should(BeZero())
		h := newHost("2", "2Gi")
		By("a live host without a record")
		renewFor(h, 0, 40)
		Consistently(allocatable).WithTimeout(2 * time.Second).Should(BeZero())

		By("its record cleared")
		Expect(testenv.ReadyHost(ctx, pool, h)).To(Succeed())
		Eventually(allocatable).Should(Equal(int64(2)))
		bound := newCopy("bound", "small", resources("1", "1Gi"), h)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 1, 1)))

		setRecord := func(f func(*runtimev1alpha1.HostAllocation)) {
			Eventually(func() error {
				rec := &runtimev1alpha1.HostAllocation{}
				if err := pool.Get(ctx, client.ObjectKey{Name: h}, rec); err != nil {
					return err
				}
				f(rec)
				return pool.Update(ctx, rec)
			}).Should(Succeed())
		}
		By("its record quarantined: no room, the bound instance still counted")
		setRecord(func(r *runtimev1alpha1.HostAllocation) {
			r.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineMissingReservation,
				InventoryNonce: "n-" + h, Since: metav1.Now()}
		})
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 1)))

		By("cleared again, then behind the restore barrier: no room")
		Expect(testenv.ReadyHost(ctx, pool, h)).To(Succeed())
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 1, 1)))
		setRecord(func(r *runtimev1alpha1.HostAllocation) {
			r.Spec.RestorePending = true
			r.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending,
				InventoryNonce: "n2-" + h, Since: metav1.Now()}
		})
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 1)))
		Expect(pool.Delete(ctx, bound)).To(Succeed())
	})

	It("reports a host added after its Lease", func() {
		// A Lease written before its Host names no incarnation of it: it is
		// no evidence, and the capacity comes only once the computelet
		// renews for the Host it registered.
		renew(ns.Name + "-h")
		newCopy("queued", "small", resources("1", "1Gi"), "")
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 1)))
		Consistently(capacity).WithArguments("small").WithTimeout(time.Second).Should(Equal(report("small", 0, 1)))

		newHost("2", "2Gi")
		Consistently(capacity).WithArguments("small").WithTimeout(time.Second).Should(Equal(report("small", 0, 1)))
		renew(ns.Name + "-h")
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 1, 1)))
	})

	It("counts a host whose computelet's clock lags far behind, as long as it renews", func() {
		// An earlier spec's host is gone, but its room may still be reported
		// for a moment: start from nothing, or the first Eventually below
		// passes on that report.
		Eventually(func() int64 { return capacity("small").Allocatable }).Should(BeZero())
		h := newHost("2", "2Gi")
		// Its record cleared while its clock was right (a clear reads the
		// Lease live by the cell's clock).
		renew(h)
		// Renewed every 200ms for two seconds each, by a clock three hours
		// behind: every renewTime is long past by the local clock.
		rctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			for rctx.Err() == nil {
				renewFor(h, 3*time.Hour, 2)
				select {
				case <-rctx.Done():
				case <-time.After(200 * time.Millisecond):
				}
			}
		}()
		DeferCleanup(func() {
			stop()
			<-done
		})
		// Earlier specs may leave instance copies of the class queued.
		allocatable := func() int64 { return capacity("small").Allocatable }
		Eventually(allocatable).Should(BeNumerically(">", 0))
		Consistently(allocatable).WithTimeout(3 * time.Second).Should(BeNumerically(">", 0))

		By("stopping the renewals")
		stop()
		<-done
		Eventually(allocatable).Should(BeZero())
	})

	It("counts no host whose Lease it only found, until it sees a renewal", func() {
		// Earlier specs' hosts may still be reported for a moment.
		allocatable := func() int64 { return capacity("small").Allocatable }
		Eventually(allocatable).Should(BeZero())
		h := newHost("2", "2Gi")
		By("a Lease written once, as fresh by its renewTime as any, and not renewed: its computelet may be gone")
		// ReadyHost writes it, after the record: the record clears on that
		// one write (a renewal after the quarantine, design §4.28), and
		// the Lease stays as it was found.
		Expect(testenv.ReadyHost(ctx, pool, h)).To(Succeed())
		Consistently(allocatable).WithTimeout(2 * time.Second).Should(BeZero())

		By("a renewal")
		renewOnceFor(h, 0, 40)
		Eventually(allocatable).Should(BeNumerically(">", 0))
	})

	It("reports no room while the cell has no CellConfiguration, and room again once it has", func() {
		allocatable := func() int64 { return capacity("small").Allocatable }
		Eventually(allocatable).Should(BeZero())
		h := newHost("2", "2Gi")
		renew(h)
		Eventually(allocatable).Should(BeNumerically(">", 0))

		By("a cell admin deleting the configuration")
		Expect(pool.Delete(ctx, &runtimev1alpha1.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellConfigurationName}})).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { testenv.SetCellConfiguration(ctx, pool, testenv.DefaultCellConfiguration()) })
		Eventually(allocatable).WithTimeout(10*time.Second).Should(BeZero(), "no room is offered that the cell would not bind")

		By("creating it again")
		testenv.SetCellConfiguration(ctx, pool, testenv.DefaultCellConfiguration())
		Eventually(allocatable).WithTimeout(10 * time.Second).Should(BeNumerically(">", 0))
	})

	It("reports again at once when a cell admin changes the configuration", func() {
		allocatable := func() int64 { return capacity("small").Allocatable }
		Eventually(allocatable).Should(BeZero())
		h := newHost("2", "2Gi")
		renew(h)
		Eventually(allocatable).Should(BeNumerically(">", 0))

		By("the host declared lost ten seconds ago, its Lost cleared: in the 3h quarantine")
		lostAt := metav1.NewTime(time.Now().Add(-10 * time.Second)).Rfc3339Copy()
		returned := runtimeac.Host(h).WithStatus(runtimeac.HostStatus().WithLostAt(lostAt).WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionLost).WithStatus(metav1.ConditionFalse).WithReason("Returned").
			WithMessage("back in service").WithLastTransitionTime(lostAt)))
		Expect(pool.Status().Apply(ctx, returned, client.FieldOwner("test-hostwatch"), client.ForceOwnership)).To(Succeed())
		Eventually(allocatable).Should(BeZero())

		By("a cell admin shortening the quarantine to five seconds: nothing but the configuration changes")
		short := testenv.DefaultCellConfiguration()
		short.LostHostQuarantine.Duration = 5 * time.Second
		testenv.SetCellConfiguration(ctx, pool, short)
		DeferCleanup(func(ctx SpecContext) { testenv.SetCellConfiguration(ctx, pool, testenv.DefaultCellConfiguration()) })
		Eventually(allocatable).WithTimeout(10*time.Second).Should(BeNumerically(">", 0),
			"without looking again, the reporter would wait for the Lease's expiry")
	})
})
