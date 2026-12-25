// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("host scheduler", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// Hosts are cluster-scoped, so every spec gets its own pool, named after
	// its namespace, and its own host names.
	hostName := func(suffix string) string { return ns.Name + "-" + suffix }

	resources := func(cpu, mem string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}
	}

	// evpnPlugin is what every host of a spec advertises by default; the
	// spec's grants pin it.
	evpnPlugin := runtimev1alpha1.NetworkPlugin{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true}
	// advertise sets the host's network plugins, as its computelet would.
	advertise := func(host string, plugins ...runtimev1alpha1.NetworkPlugin) {
		status := runtimeac.HostStatus()
		for _, p := range plugins {
			np := runtimeac.NetworkPlugin().WithName(p.Name).WithDeviceKinds(p.DeviceKinds...).WithReady(p.Ready)
			if p.Capacity > 0 {
				np.WithCapacity(p.Capacity)
			} else {
				np.WithUnlimited(true) // as the computelet advertises an ERI capacity of 0
			}
			status.WithNetworkPlugins(np)
		}
		Expect(pool.Status().Apply(ctx, runtimeac.Host(host).WithStatus(status), client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
	}

	// setReady writes the host's Ready condition as its computelet would
	// (under a field manager of its own, so advertising plugins keeps it).
	setReady := func(host string, status metav1.ConditionStatus) { markReady(ctx, host, status) }

	// newHost creates a Ready host of the cell that advertises evpnPlugin.
	newHost := func(suffix, cpu, mem string) string {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: hostName(suffix), Labels: map[string]string{}},
			Spec:       runtimev1alpha1.HostSpec{Resources: resources(cpu, mem)},
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) }, ctx)
		advertise(h.Name, evpnPlugin)
		setReady(h.Name, metav1.ConditionTrue)
		return h.Name
	}

	// renewIn writes the host's Lease in namespace as its computelet would,
	// for seconds, at renewTime by the computelet's clock.
	renewIn := func(namespace, host string, renewTime time.Time, seconds int32) {
		lease := coordinationv1ac.Lease(host, namespace).
			WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, host)).
				WithLeaseDurationSeconds(seconds).
				WithRenewTime(metav1.NewMicroTime(renewTime)))
		Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
	}
	// renew renews the host's Lease now for 40 seconds, twice: the
	// scheduler takes a host only once it saw a renewal happen
	// (liveness.Observer.Renewed), not by a renewTime it merely found.
	renew := func(host string) {
		renewIn(runtimev1alpha1.DefaultHostLeaseNamespace, host, time.Now(), 40)
		renewIn(runtimev1alpha1.DefaultHostLeaseNamespace, host, time.Now(), 40)
		// Its record clears on an inventory of the Lease's session (cell
		// allocation and fencing design §4.19), as its computelet's would;
		// a Lease written before its Host has none.
		if pool.Get(ctx, client.ObjectKey{Name: host}, &runtimev1alpha1.Host{}) == nil {
			Expect(testenv.ReadyHost(ctx, pool, host)).To(Succeed())
		}
	}

	// newInstance creates an Active instance copy of the given size on this
	// spec's pool, with one interface eth0 whose grant is <name>.eth0.
	newInstance := func(name, cpu, mem string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelCell: testCell, runtimev1alpha1.LabelMachineUID: "m-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Power:      runtimev1alpha1.PowerOn,
				Class:      runtimev1alpha1.InstanceClass{Name: "c-" + cpu, Resources: resources(cpu, mem)},
				CellRef:    &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}},
			},
		}
		Expect(pool.Create(ctx, inst)).To(Succeed())
		return inst
	}

	// withVolume has inst name volume, whose grant copy is called grant: a host
	// holds no other.
	withVolume := func(inst *runtimev1alpha1.MachineInstance, volume, grant string) {
		Eventually(func() error {
			if err := pool.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
				return err
			}
			inst.Spec.Volumes = append(inst.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: volume, AttachmentName: grant})
			return pool.Update(ctx, inst)
		}).Should(Succeed())
	}

	// newGrant creates inst's eth0 grant copy at epoch, in phase, owned by
	// inst as the broker owns the copies it delivers (PluginUsage counts
	// only those).
	newGrant := func(inst *runtimev1alpha1.MachineInstance, epoch int64, phase runtimev1alpha1.GrantPhase) *runtimev1alpha1.NetworkAttachment {
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: inst.Name + ".eth0", OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
				Epoch:   epoch, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(pool.Create(ctx, na)).To(Succeed())
		na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: phase, Context: []byte("ctx")}
		Expect(pool.Status().Update(ctx, na)).To(Succeed())
		return na
	}

	hostOf := func(name string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := pool.Get(ctx, key(name), inst); err != nil || inst.Spec.HostRef == nil {
			return ""
		}
		return inst.Spec.HostRef.Name
	}

	hostScheduledReason := func(name string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := pool.Get(ctx, key(name), inst); err != nil {
			return ""
		}
		if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled); c != nil {
			return c.Reason
		}
		return ""
	}

	BeforeEach(func() {
		// A cell has no Namespace objects (cell-apiserver spec §3.4): a namespace is a name.
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SimpleNameGenerator.GenerateName("hostsched-")}}
		deleteInstances(ns.Name)
	})

	It("binds an instance to a live host that fits and reports HostScheduled", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)

		Eventually(hostOf).WithArguments("web").Should(Equal(h))
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
			g.Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, h))
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostScheduled))
			g.Expect(c.ObservedGeneration).To(Equal(inst.Generation))
		}).Should(Succeed())
	})

	// The scheduler's instance reconciler confirms the entry it reserved
	// while its record reconciler settles the same entry: unserialized,
	// one of the two writes failed on the record's revision (33 % of
	// record writes at a burst, B7.4b.13). RecordLocks makes them take
	// turns; the later one finds the entry confirmed and writes nothing.
	It("places a burst without its own record writes conflicting", func() {
		hosts := []string{newHost("a", "100", "100Gi"), newHost("b", "100", "100Gi")}
		for _, h := range hosts {
			renew(h)
		}
		before := cellEnv.Metrics()
		const n = 16
		for i := range n {
			newGrant(newInstance(fmt.Sprintf("b%d", i), "100m", "64Mi"), 1, runtimev1alpha1.GrantPhaseReady)
		}
		for i := range n {
			Eventually(hostScheduledReason).WithArguments(fmt.Sprintf("b%d", i)).Should(Equal(runtimev1alpha1.ReasonHostScheduled))
		}
		writes, conflicts := 0.0, 0.0
		for k, v := range requests(cellEnv.Metrics(), before) {
			if k.resource == "hostallocations" && writeVerb(k.verb) {
				writes += v
				if k.code == "409" {
					conflicts += v
				}
			}
		}
		Expect(writes).To(BeNumerically(">=", 2*n), "a reserve and a confirm per placement")
		Expect(conflicts).To(BeZero(), "of %v record writes", writes)
	})

	It("binds nothing to a live host that is not Ready, and binds once it is", func() {
		h := newHost("a", "2", "2Gi")
		setReady(h, metav1.ConditionFalse)
		renew(h)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Consistently(hostOf).WithArguments("web").WithTimeout(3*time.Second).Should(BeEmpty(), "its Lease is live, but it is not Ready")
		Expect(hostScheduledReason("web")).To(Equal(runtimev1alpha1.ReasonProviderIneligible))

		By("its computelet reporting it Ready")
		setReady(h, metav1.ConditionTrue)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("waits while a grant copy is missing, not Ready, or of another epoch", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		inst := newInstance("web", "1", "1Gi")
		Consistently(hostOf).WithArguments("web").WithTimeout(2*time.Second).Should(BeEmpty(), "grant copy missing")

		na := newGrant(inst, 2, runtimev1alpha1.GrantPhaseConstrained)
		Consistently(hostOf).WithArguments("web").WithTimeout(2*time.Second).Should(BeEmpty(), "grant not Ready")

		na.Status.Phase = runtimev1alpha1.GrantPhaseReady
		Expect(pool.Status().Update(ctx, na)).To(Succeed())
		Consistently(hostOf).WithArguments("web").WithTimeout(2*time.Second).Should(BeEmpty(), "grant of another epoch")

		By("replacing the grant by one of the instance's epoch")
		Expect(pool.Delete(ctx, na)).To(Succeed())
		newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("binds an instance only to a host whose plugins realize every NIC, and names the NIC otherwise", func() {
		other := newHost("other", "2", "2Gi")
		advertise(other, runtimev1alpha1.NetworkPlugin{Name: "routed.test", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true})
		renew(other)
		inst := newInstance("web", "1", "1Gi")
		newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady) // pins evpn, which "other" lacks

		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web"), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
			g.Expect(c.Message).To(ContainSubstring("interface eth0: plugin evpn is not offered (host " + other + ")"))
		}).Should(Succeed())

		By("a host that advertises the plugin takes it")
		h := newHost("a", "2", "2Gi")
		renew(h)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("binds no more NICs of a plugin to a host than its capacity", func() {
		h := newHost("a", "4", "4Gi")
		advertise(h, runtimev1alpha1.NetworkPlugin{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true, Capacity: 1})
		renew(h)
		newGrant(newInstance("first", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("first").Should(Equal(h))

		newGrant(newInstance("second", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("second"), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
			g.Expect(c.Message).To(ContainSubstring("interface eth0: plugin evpn at capacity 1 has no room for the instance's 1 NIC(s) on it (host " + h + ")"))
		}).Should(Succeed())
		Consistently(hostOf).WithArguments("second").WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	It("keeps a bound instance on a host that stops advertising its plugin, and binds nothing new there", func() {
		h := newHost("a", "4", "4Gi")
		renew(h)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))

		By("the host dropping every plugin")
		advertise(h)
		newGrant(newInstance("late", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostScheduledReason).WithArguments("late").Should(Equal(runtimev1alpha1.ReasonNoFit))
		Consistently(hostOf).WithArguments("web").WithTimeout(2*time.Second).Should(Equal(h), "a binding is never taken back for its plugins")
		Expect(hostOf("late")).To(BeEmpty())
	})

	It("binds a migration target only to a host of its group whose plugins realize its NICs", func() {
		group := func(host string) {
			h := &runtimev1alpha1.Host{}
			Expect(pool.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			if h.Labels == nil {
				h.Labels = map[string]string{}
			}
			h.Labels[runtimev1alpha1.LabelLiveMigration] = "true"
			h.Labels[runtimev1alpha1.LabelMigrationGroup] = "g1"
			Expect(pool.Update(ctx, h)).To(Succeed())
		}
		plain := newHost("plain", "2", "2Gi") // has evpn, but takes no live migration
		renew(plain)
		routed := newHost("routed", "2", "2Gi")
		group(routed)
		advertise(routed, runtimev1alpha1.NetworkPlugin{Name: "routed.test", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true})
		renew(routed)

		target := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web", Labels: map[string]string{runtimev1alpha1.LabelCell: testCell, runtimev1alpha1.LabelMachineUID: "m-web"}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef:     runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-web")},
				Epoch:          1,
				Role:           runtimev1alpha1.RoleMigrationTarget,
				MigrationGroup: "g1",
				Power:          runtimev1alpha1.PowerOn,
				Class:          runtimev1alpha1.InstanceClass{Name: "c-1", Resources: resources("1", "1Gi")},
				CellRef:        &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
				Interfaces:     []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}},
			},
		}
		Expect(pool.Create(ctx, target)).To(Succeed())
		newGrant(target, 1, runtimev1alpha1.GrantPhaseReady)

		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web"), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
			g.Expect(c.Message).To(ContainSubstring("interface eth0: plugin evpn is not offered (host " + routed + ")"))
			g.Expect(c.Message).NotTo(ContainSubstring(plain), "a host the target could never take is not named")
		}).Should(Succeed())

		By("a host of its group with the plugin takes it")
		h := newHost("evpn", "2", "2Gi")
		group(h)
		renew(h)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("reports NoFit and binds once a bound instance is deleted", func() {
		h := newHost("a", "1", "1Gi")
		renew(h)
		first := newInstance("first", "1", "1Gi")
		newGrant(first, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("first").Should(Equal(h))

		newGrant(newInstance("second", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostScheduledReason).WithArguments("second").Should(Equal(runtimev1alpha1.ReasonNoFit))
		Expect(hostOf("second")).To(BeEmpty())

		Expect(pool.Delete(ctx, first)).To(Succeed())
		Eventually(hostOf).WithArguments("second").Should(Equal(h))
	})

	It("binds a waiting instance once a host is added", func() {
		// A Lease written before its Host names no incarnation of it: it is
		// no evidence, and the room comes only once the computelet renews
		// for the Host it registered.
		renew(hostName("late"))
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostScheduledReason).WithArguments("web").Should(Equal(runtimev1alpha1.ReasonNoFit))
		Consistently(hostScheduledReason).WithArguments("web").WithTimeout(time.Second).Should(Equal(runtimev1alpha1.ReasonNoFit))

		h := newHost("late", "2", "2Gi")
		Consistently(hostOf).WithArguments("web").WithTimeout(time.Second).Should(BeEmpty())
		renew(h)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("never binds to a host whose Lease is stale, and binds once it is renewed again", func() {
		h := newHost("a", "2", "2Gi")
		By("renewing the Lease once, for a second, and letting it lapse")
		renewIn(runtimev1alpha1.DefaultHostLeaseNamespace, h, time.Now(), 1)
		time.Sleep(1500 * time.Millisecond)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostScheduledReason).WithArguments("web").Should(Equal(runtimev1alpha1.ReasonProviderIneligible))
		Consistently(hostOf).WithArguments("web").WithTimeout(2 * time.Second).Should(BeEmpty())

		By("renewing the Lease")
		renew(h)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("binds nothing to a host whose Lease it found at its start until it sees a renewal, and binds after one", func() {
		// The Lease was written before this scheduler started, as fresh by
		// its renewTime as any: its computelet may have died while the cell
		// was down. Only a renewal this scheduler sees counts.
		h := newHost("a", "2", "2Gi")
		renewIn(hiddenLeases, h, time.Now(), 40)
		Expect(testenv.ReadyHost(ctx, pool, h)).To(Succeed()) // its record cleared, under a Lease only found
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		r := &hostscheduler.Reconciler{Client: pool, LeaseNamespace: hiddenLeases, Config: cellconfig.NewReader(pool).Get}
		reconcile := func() {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
			Expect(err).NotTo(HaveOccurred())
		}

		reconcile()
		Expect(hostOf("web")).To(BeEmpty(), "a Lease found at the start is no renewal seen")
		Expect(hostScheduledReason("web")).To(Equal(runtimev1alpha1.ReasonProviderIneligible))
		reconcile()
		Expect(hostOf("web")).To(BeEmpty(), "looking again at the same renewTime sees no renewal")

		By("renewing the Lease")
		renewIn(hiddenLeases, h, time.Now(), 40)
		reconcile()
		Expect(hostOf("web")).To(Equal(h))
	})

	It("binds to a lost host as soon as it has returned", func() {
		h := newHost("returned", "2", "2Gi")
		renew(h)
		lost := func(status metav1.ConditionStatus, reason string) {
			GinkgoHelper()
			Expect(pool.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().WithConditions(metav1ac.Condition().
				WithType(runtimev1alpha1.ConditionLost).WithStatus(status).WithReason(reason).
				WithMessage("").WithLastTransitionTime(metav1.Now()))), client.FieldOwner("test-hostwatch"), client.ForceOwnership)).To(Succeed())
		}
		lost(metav1.ConditionTrue, runtimev1alpha1.ReasonLeaseExpired)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostScheduledReason).WithArguments("web").Should(Equal(runtimev1alpha1.ReasonNoFit))
		Consistently(hostOf).WithArguments("web").WithTimeout(time.Second).Should(BeEmpty(), "it is Lost")

		lost(metav1.ConditionFalse, runtimev1alpha1.ReasonHostReturned)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("binds nothing while the cell has no configuration, and goes on once a cell admin created it", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		DeferCleanup(testenv.SetCellConfiguration, ctx, pool, testenv.DefaultCellConfiguration())
		Expect(pool.Delete(ctx, &runtimev1alpha1.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellConfigurationName}})).To(Succeed())
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Consistently(hostOf).WithArguments("web").WithTimeout(2 * time.Second).Should(BeEmpty())

		testenv.SetCellConfiguration(ctx, pool, testenv.DefaultCellConfiguration())
		Eventually(hostOf).WithArguments("web").WithTimeout(10 * time.Second).Should(Equal(h))
	})

	It("binds to a host whose computelet's clock lags far behind, as long as it renews", func() {
		h := newHost("a", "2", "2Gi")
		// Renewed every 200ms for a second each, by a clock three hours
		// behind: every renewTime is long past by the local clock. Its
		// record clears all the same: the clear takes a renewal the cell saw
		// after the quarantine (design §4.28), whatever its renewTime.
		rctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			for rctx.Err() == nil {
				renewIn(runtimev1alpha1.DefaultHostLeaseNamespace, h, time.Now().Add(-3*time.Hour), 1)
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
		// Past the first renewal's second, so only renewing keeps it live.
		time.Sleep(2 * time.Second)
		Expect(testenv.ReportReady(ctx, pool, h, "evpn")).To(Succeed())
		Expect(testenv.ReportInventory(ctx, pool, h)).To(Succeed())
		Eventually(func(g Gomega) {
			rec := &runtimev1alpha1.HostAllocation{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
			g.Expect(rec.Spec.Quarantine).To(BeNil())
		}).Should(Succeed(), "the scheduler clears the record on the lagging host's renewals")
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
	})

	It("packs instances onto the most allocated host, ties going to the smallest name", func() {
		a := newHost("a", "4", "4Gi")
		b := newHost("b", "4", "4Gi")
		renew(a)
		renew(b)

		newGrant(newInstance("first", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("first").Should(Equal(a), "equally empty hosts: the smallest name")

		newGrant(newInstance("second", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("second").Should(Equal(a), "the most allocated host that fits")
		Expect(b).NotTo(BeEmpty())
	})

	It("counts its own bindings in the record before its cache shows them, so a host is never double-booked", func() {
		// The Lease is in a namespace the suite's scheduler does not read, so
		// it sees the host without a Lease and leaves these instances alone.
		h := newHost("a", "1", "1Gi")
		renewIn(hiddenLeases, h, time.Now(), 40)
		// Its record clears on an inventory under a Lease the suite's
		// scheduler only finds (written once), so it takes nothing here.
		Expect(testenv.ReadyHost(ctx, pool, h)).To(Succeed())
		a, b := newInstance("a", "1", "1Gi"), newInstance("b", "1", "1Gi")
		newGrant(a, 1, runtimev1alpha1.GrantPhaseReady)
		newGrant(b, 1, runtimev1alpha1.GrantPhaseReady)

		r := &hostscheduler.Reconciler{
			Client:         hostRefHidingClient{pool},
			LeaseNamespace: hiddenLeases,
			Config:         cellconfig.NewReader(pool).Get,
		}
		reconcile := func(inst *runtimev1alpha1.MachineInstance) {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
			Expect(err).NotTo(HaveOccurred())
		}
		// This scheduler first finds the Lease, then sees it renewed.
		reconcile(a)
		Expect(hostOf("a")).To(BeEmpty(), "a Lease only found is no renewal seen")
		renewIn(hiddenLeases, h, time.Now(), 40)

		reconcile(a)
		Expect(hostOf("a")).To(Equal(h))
		reconcile(b)
		Expect(hostOf("b")).To(BeEmpty(), "the host's only room went to a, which the listed instances do not show bound")
		Expect(hostScheduledReason("b")).To(Equal(runtimev1alpha1.ReasonNoFit))

		By("deleting a, whose entry the record then releases")
		Expect(pool.Delete(ctx, a)).To(Succeed())
		Eventually(func() string { reconcile(b); return hostOf("b") }).Should(Equal(h))
	})

	It("keeps two copies of one Machine off one host even before its cache shows the first bound", func() {
		// As above, the Leases are hidden from the suite's scheduler.
		a, b := newHost("a", "2", "2Gi"), newHost("b", "2", "2Gi")
		renewIn(hiddenLeases, a, time.Now(), 40)
		renewIn(hiddenLeases, b, time.Now(), 40)
		Expect(testenv.ReadyHost(ctx, pool, a)).To(Succeed())
		Expect(testenv.ReadyHost(ctx, pool, b)).To(Succeed())
		sibling := func(name string, epoch int64, role runtimev1alpha1.Role) *runtimev1alpha1.MachineInstance {
			inst := newInstance(name, "1", "1Gi")
			inst.Labels[runtimev1alpha1.LabelMachineUID] = "m-web"
			inst.Spec.Epoch, inst.Spec.Role = epoch, role
			inst.Spec.MachineRef = runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}
			Expect(pool.Update(ctx, inst)).To(Succeed())
			newGrant(inst, epoch, runtimev1alpha1.GrantPhaseReady)
			return inst
		}
		e1, e2 := sibling("web-e1", 1, runtimev1alpha1.RoleActive), sibling("web-e2", 2, runtimev1alpha1.RoleActive)

		r := &hostscheduler.Reconciler{
			Client:         hostRefHidingClient{pool},
			LeaseNamespace: hiddenLeases,
			Config:         cellconfig.NewReader(pool).Get,
		}
		reconcile := func(inst *runtimev1alpha1.MachineInstance) {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
			Expect(err).NotTo(HaveOccurred())
		}
		// This scheduler first finds the Leases, then sees them renewed.
		reconcile(e1)
		Expect(hostOf("web-e1")).To(BeEmpty(), "a Lease only found is no renewal seen")
		renewIn(hiddenLeases, a, time.Now(), 40)
		renewIn(hiddenLeases, b, time.Now(), 40)

		reconcile(e1)
		Expect(hostOf("web-e1")).To(Equal(a), "the hosts tie, and a has the smaller name")
		reconcile(e2)
		Expect(hostOf("web-e2")).To(Equal(b),
			"a is now the more allocated host and has room, but its record holds e1, which the listed instances do not show bound")
	})

	// B7.4b.11 Step 2 (cell allocation and fencing design §4.4): a placement
	// writes the reservation, the binding, the confirmation, the grant
	// labels and the status, in that order. A conflict on the reservation
	// reads the record again; a refusal leaves the host out for the pass; a
	// conflict on the binding leaves the entry Reserved.
	It("places through the host's record: reserve, bind, confirm, label, status", func() {
		// As above, the Leases are hidden from the suite's scheduler, and the
		// records cleared under Leases it only finds.
		a, b := newHost("a", "2", "2Gi"), newHost("b", "2", "2Gi")
		for _, h := range []string{a, b} {
			renewIn(hiddenLeases, h, time.Now(), 40)
			Expect(testenv.ReadyHost(ctx, pool, h)).To(Succeed())
		}
		w := &writeLog{Client: pool, fail: map[string]error{}}
		r := &hostscheduler.Reconciler{Client: w, APIReader: pool, LeaseNamespace: hiddenLeases, Config: cellconfig.NewReader(pool).Get}
		reconcile := func(inst *runtimev1alpha1.MachineInstance) {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
			Expect(err).NotTo(HaveOccurred())
		}
		web := newInstance("web", "1", "1Gi")
		newGrant(web, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostScheduledReason).WithArguments("web").Should(Equal(runtimev1alpha1.ReasonProviderIneligible))
		reconcile(web) // finds the Leases
		for _, h := range []string{a, b} {
			renewIn(hiddenLeases, h, time.Now(), 40)
		}
		entries := func(host string) map[string]runtimev1alpha1.AllocationState {
			rec := &runtimev1alpha1.HostAllocation{}
			Expect(pool.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
			out := map[string]runtimev1alpha1.AllocationState{}
			for _, e := range rec.Spec.Entries {
				out[e.Instance.Name] = e.State
			}
			return out
		}

		By("a conflict on the reservation reads the record again")
		w.fail["update hostallocations/"+a] = apierrors.NewConflict(runtimev1alpha1.Resource("hostallocations"), a, errors.New("injected"))
		before := len(w.log())
		reconcile(web)
		// The suite's scheduler follows the binding as soon as it sees it,
		// and may label the grant first: then this one finds it labelled.
		Expect(w.log()[before:]).To(Or(Equal([]string{
			"update hostallocations/" + a, // 409
			"update hostallocations/" + a, // reserve
			"apply machineinstances/web",  // bind
			"update hostallocations/" + a, // confirm
			"apply networkattachments/web.eth0",
			"status machineinstances/web",
		}), Equal([]string{
			"update hostallocations/" + a,
			"update hostallocations/" + a,
			"apply machineinstances/web",
			"update hostallocations/" + a,
			"status machineinstances/web",
		})))
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key("web.eth0"), na)).To(Succeed())
		Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, a))
		Expect(hostOf("web")).To(Equal(a))
		Expect(entries(a)).To(HaveKeyWithValue("web", runtimev1alpha1.AllocationBound))

		By("a refusal leaves the host out for the pass")
		db := newInstance("db", "1", "1Gi")
		newGrant(db, 1, runtimev1alpha1.GrantPhaseReady)
		// The suite's scheduler, which takes none of these hosts, says so
		// first: its write would move the revision under the reservation.
		Eventually(hostScheduledReason).WithArguments("db").Should(Equal(runtimev1alpha1.ReasonNoFit))
		w.fail["update hostallocations/"+a] = apierrors.NewForbidden(runtimev1alpha1.Resource("hostallocations"), a, errors.New("injected"))
		reconcile(db)
		Expect(hostOf("db")).To(Equal(b), "a, the more allocated, refused")
		Expect(entries(b)).To(HaveKeyWithValue("db", runtimev1alpha1.AllocationBound))

		By("a conflict on the binding leaves the entry Reserved")
		x := newInstance("x", "1", "1Gi")
		newGrant(x, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostScheduledReason).WithArguments("x").Should(Equal(runtimev1alpha1.ReasonNoFit))
		w.fail["apply machineinstances/x"] = apierrors.NewConflict(runtimev1alpha1.Resource("machineinstances"), "x", errors.New("injected"))
		reconcile(x)
		Expect(hostOf("x")).To(BeEmpty())
		ea, eb := entries(a), entries(b)
		Expect([]runtimev1alpha1.AllocationState{ea["x"], eb["x"]}).To(ConsistOf(runtimev1alpha1.AllocationReserved, runtimev1alpha1.AllocationState("")))
		By("the next pass binds it; one record holds it")
		// (The suite's scheduler may write x's HostScheduled meanwhile, which
		// moves its revision past the reservation: the record then releases
		// it, and the pass reserves anew.)
		Eventually(func() string { reconcile(x); return hostOf("x") }).ShouldNot(BeEmpty())
		held := hostOf("x")
		Eventually(func() map[string]runtimev1alpha1.AllocationState { return entries(held) }).Should(HaveKeyWithValue("x", runtimev1alpha1.AllocationBound))
		for _, h := range []string{a, b} {
			if h != held {
				Eventually(func() map[string]runtimev1alpha1.AllocationState { return entries(h) }).ShouldNot(HaveKey("x"))
			}
		}
	})

	It("does not re-apply the binding of an instance its cache shows bound", func() {
		// A bind names a Host that exists, through a reservation in its
		// record (B-bind); its Lease is never renewed, so the suite's
		// scheduler places nothing there.
		h := newHost("a", "2", "2Gi")
		inst := newInstance("web", "1", "1Gi")
		Expect(testenv.Bind(ctx, pool, inst, h)).To(Succeed())

		applies := &applyCountingClient{Client: pool}
		r := &hostscheduler.Reconciler{Client: applies, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: cellconfig.NewReader(pool).Get}
		for range 2 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(applies.n).To(BeZero(), "a bound instance's hostRef and label were applied again")
		Expect(hostScheduledReason("web")).To(Equal(runtimev1alpha1.ReasonHostScheduled))
	})

	// A binding without its host label could once be restored by the
	// scheduler; the cell now refuses to store one (the label always names
	// spec.hostRef, cell-apiserver spec §4.4).
	It("cannot be given a binding without its host label", func() {
		inst := newInstance("web", "1", "1Gi")
		inst.Spec.HostRef = &runtimev1alpha1.HostReference{Name: hostName("a"), UID: "host-uid", Generation: "x"}
		err := pool.Update(ctx, inst)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})

	It("wakes only the bindable unbound instances of a pool when room may have appeared", func() {
		ready := newInstance("ready", "1", "1Gi")
		newGrant(ready, 1, runtimev1alpha1.GrantPhaseReady)
		newInstance("waiting", "1", "1Gi") // its grant copy is missing

		// Bound through a reservation on a Host that exists (B-bind); its
		// Lease is never renewed, so the suite's scheduler binds nothing
		// else there.
		h := newHost("a", "2", "2Gi")
		bound := newInstance("bound", "1", "1Gi")
		newGrant(bound, 1, runtimev1alpha1.GrantPhaseReady)
		Expect(testenv.Bind(ctx, pool, bound, h)).To(Succeed())

		terminating := newInstance("terminating", "1", "1Gi")
		newGrant(terminating, 1, runtimev1alpha1.GrantPhaseReady)
		// Patches, not updates: the suite's scheduler writes these instances' status.
		patch := client.MergeFrom(terminating.DeepCopy())
		terminating.Finalizers = []string{"test.ectobase.dev/hold"}
		Expect(pool.Patch(ctx, terminating, patch)).To(Succeed())
		Expect(pool.Delete(ctx, terminating)).To(Succeed())
		DeferCleanup(func() {
			Expect(pool.Get(ctx, key("terminating"), terminating)).To(Succeed())
			patch := client.MergeFrom(terminating.DeepCopy())
			terminating.Finalizers = nil
			Expect(pool.Patch(ctx, terminating, patch)).To(Succeed())
		})

		r := &hostscheduler.Reconciler{Client: pool, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace}
		Expect(hostscheduler.Unbound(r, ctx)).To(ConsistOf(
			reconcile.Request{NamespacedName: key("ready")}))
	})

	// letGo drops the computelet's finalizer from the instance name, which the
	// scheduler put on with its binding, as its host's computelet does once it
	// released everything.
	letGo := func(name string) {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		Expect(applyutil.DropFinalizer(ctx, pool, pool, inst, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
	}

	// rejectAs reports, as host's computelet would after its release, that host
	// cannot fit the instance name: status.host and Ready=False/NoFit at the
	// copy's current generation.
	rejectAs := func(host, name string) {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).NotTo(BeNil())
			g.Expect(inst.Spec.HostRef.Name).To(Equal(host))
			obj := runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
				WithHost(host).
				WithConditions(metav1ac.Condition().
					WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionFalse).
					WithReason(runtimev1alpha1.ReasonNoFit).WithMessage("host " + host + " cannot fit the machine").
					WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())))
			g.Expect(pool.Status().Apply(ctx, obj, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		}).Should(Succeed())
	}

	It("binds a copy its host rejected for want of room to another host, and never back", func() {
		a, b := newHost("a", "4", "4Gi"), newHost("b", "4", "4Gi")
		renew(a)
		renew(b)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(a), "ties go to the smallest name")

		By("its computelet rejecting it, having released everything")
		rejectAs(a, "web")
		letGo("web")
		Eventually(hostOf).WithArguments("web").Should(Equal(b))
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
		Expect(inst.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationRejectedHosts, a))
		Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, b))
		// B7.4b.11 Step 3: the takeback releases its entry on a.
		holds := func(host string) bool {
			rec := &runtimev1alpha1.HostAllocation{}
			Expect(pool.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
			return slices.ContainsFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return e.InstanceUID == inst.UID })
		}
		Expect(holds(a)).To(BeFalse(), "a's entry is released with the unbind")
		Expect(holds(b)).To(BeTrue())

		By("b rejecting it too: no host is left, and it waits")
		rejectAs(b, "web")
		letGo("web")
		Eventually(hostScheduledReason).WithArguments("web").Should(Equal(runtimev1alpha1.ReasonRejected), "every host rejected it: the operator is told")
		Consistently(hostOf).WithArguments("web").WithTimeout(2 * time.Second).Should(BeEmpty())
		Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
		Expect(inst.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationRejectedHosts, a+","+b))
		Expect(inst.Labels).NotTo(HaveKey(runtimev1alpha1.LabelHost))
	})

	It("takes back a rejected copy whose spec changed before its computelet let go of it", func() {
		a, b := newHost("a", "4", "4Gi"), newHost("b", "4", "4Gi")
		renew(a)
		renew(b)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(a))
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
		Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), inst)).To(Succeed())
		rejectAs(a, "web")

		By("the spec changing, a new generation, while the computelet still releases")
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
			inst.Spec.Power = runtimev1alpha1.PowerOff
			g.Expect(pool.Update(ctx, inst)).To(Succeed())
		}).Should(Succeed())
		Consistently(hostOf).WithArguments("web").WithTimeout(time.Second).Should(Equal(a))

		By("the computelet letting go")
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
			inst.Finalizers = nil
			g.Expect(pool.Update(ctx, inst)).To(Succeed())
		}).Should(Succeed())
		Eventually(hostOf).WithArguments("web").Should(Equal(b))
	})

	It("keeps a rejected copy bound while its computelet still holds it", func() {
		a, b := newHost("a", "4", "4Gi"), newHost("b", "4", "4Gi")
		renew(a)
		renew(b)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(a))
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
		Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), inst)).To(Succeed())
		DeferCleanup(func() {
			Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
			inst.Finalizers = nil
			Expect(pool.Update(ctx, inst)).To(Succeed())
		})

		rejectAs(a, "web")
		Consistently(hostOf).WithArguments("web").WithTimeout(2*time.Second).Should(Equal(a), "the computelet is still releasing it there")
	})

	labelOf := func(grant string) string {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := pool.Get(ctx, key(grant), na); err != nil {
			return "<" + err.Error() + ">"
		}
		return na.Labels[runtimev1alpha1.LabelHost]
	}

	It("labels the grant copies the bound instance controls with its host, under its own field manager (§4.4)", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		inst := newInstance("web", "1", "1Gi")
		na := newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(h))

		got := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key(na.Name), got)).To(Succeed())
		var managers []string
		for _, f := range got.ManagedFields {
			if f.FieldsV1 != nil && strings.Contains(f.FieldsV1.GetRawString(), runtimev1alpha1.LabelHost) {
				managers = append(managers, f.Manager)
			}
		}
		Expect(managers).To(ConsistOf(hostscheduler.BindingFieldManager))
	})

	// appendNIC appends interface iface to bound instance name, with its
	// grant copy name.iface (plugin evpn, Ready, controlled by the
	// instance), as the broker delivers an interface added to a running
	// Machine (design §4.16 step 1).
	appendNIC := func(name, iface string) {
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(func() error {
			if err := pool.Get(ctx, key(name), inst); err != nil {
				return err
			}
			inst.Spec.Interfaces = append(inst.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: iface, AttachmentName: name + "." + iface})
			return pool.Update(ctx, inst)
		}).Should(Succeed())
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name + "." + iface, OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: iface, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
		Expect(pool.Create(ctx, na)).To(Succeed())
		na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")}
		Expect(pool.Status().Update(ctx, na)).To(Succeed())
	}
	// slotsOf is the interfaces of name's entry in host's record.
	slotsOf := func(g Gomega, host, name string) []runtimev1alpha1.AllocationInterface {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(pool.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		for _, e := range rec.Spec.Entries {
			if e.InstanceUID == inst.UID {
				return e.Interfaces
			}
		}
		return nil
	}
	interfacesReserved := func(g Gomega, name string) *metav1.Condition {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		return meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionInterfacesReserved)
	}

	It("gives a returned host nothing new until it let go of the Machine that was recovered elsewhere, and leaves the others alone", func() {
		h := newHost("returned", "4", "4Gi")
		renew(h)
		for _, name := range []string{"gone", "kept"} {
			newGrant(newInstance(name, "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
			Eventually(hostOf).WithArguments(name).Should(Equal(h))
		}
		By("the host is lost, one Machine is recovered, and the host is back")
		gone := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("gone"), gone)).To(Succeed())
		patch := client.MergeFrom(gone.DeepCopy())
		metav1.SetMetaDataAnnotation(&gone.ObjectMeta, testenv.AnnotationNotLetGo, "")
		Expect(pool.Patch(ctx, gone, patch)).To(Succeed())
		Expect(pool.Status().Apply(ctx, runtimeac.MachineInstance(gone.Name, ns.Name).WithUID(gone.UID).WithStatus(runtimeac.MachineInstanceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonHostLost).
			WithMessage("").WithLastTransitionTime(metav1.Now()))), client.FieldOwner("test-hostwatch"), client.ForceOwnership)).To(Succeed())
		Expect(pool.Delete(ctx, gone)).To(Succeed())
		Expect(pool.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionLost).WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonHostReturned).
			WithMessage("").WithLastTransitionTime(metav1.Now()))), client.FieldOwner("test-hostwatch"), client.ForceOwnership)).To(Succeed())

		newGrant(newInstance("new", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		appendNIC("kept", "eth1")
		Eventually(hostScheduledReason).WithArguments("new").Should(Equal(runtimev1alpha1.ReasonProviderIneligible))
		Eventually(func(g Gomega) {
			c := interfacesReserved(g, "kept")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Message).To(ContainSubstring("still lets go of " + ns.Name + "/gone"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(hostOf("new")).To(BeEmpty())
			g.Expect(slotsOf(g, h, "kept")).To(HaveLen(1))
			g.Expect(hostOf("kept")).To(Equal(h))
		}).WithTimeout(time.Second).Should(Succeed())

		letGo("gone")
		Eventually(hostOf).WithArguments("new").Should(Equal(h))
		Eventually(func(g Gomega) { g.Expect(slotsOf(g, h, "kept")).To(HaveLen(2)) }).WithTimeout(30 * time.Second).Should(Succeed())
	})

	It("reserves a NIC slot for an interface added to a bound instance before it labels its grant copy (§4.16 NIC delta)", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
		Eventually(labelOf).WithArguments("web.eth0").Should(Equal(h))

		appendNIC("web", "eth1")
		Eventually(func(g Gomega) {
			g.Expect(slotsOf(g, h, "web")).To(ContainElement(runtimev1alpha1.AllocationInterface{Name: "eth1", Attachment: "web.eth1", Plugin: "evpn"}))
			g.Expect(labelOf("web.eth1")).To(Equal(h), "labelled once its slot is reserved")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(interfacesReserved(g, "web")).To(BeNil(), "no slot was ever missing for long")
		}).
			WithTimeout(time.Second).Should(Succeed())

		By("the interface removed and its grant copy deleted: the slot is released (NIC shrink)")
		Eventually(func() error {
			inst := &runtimev1alpha1.MachineInstance{}
			if err := pool.Get(ctx, key("web"), inst); err != nil {
				return err
			}
			inst.Spec.Interfaces = inst.Spec.Interfaces[:1]
			return pool.Update(ctx, inst)
		}).Should(Succeed())
		Expect(pool.Delete(ctx, &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.eth1"}})).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(slotsOf(g, h, "web")).To(Equal([]runtimev1alpha1.AllocationInterface{{Name: "eth0", Attachment: "web.eth0", Plugin: "evpn"}}))
		}).Should(Succeed())
	})

	It("binds an instance that only holds a place without any grant copy, keeps its room and its NIC slot, and labels its copies once they come", func() {
		full, h := newHost("a", "2", "2Gi"), newHost("b", "2", "2Gi")
		advertise(full, runtimev1alpha1.NetworkPlugin{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true, Capacity: 1})
		advertise(h, runtimev1alpha1.NetworkPlugin{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true, Capacity: 1})
		renew(full)
		newGrant(newInstance("first", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("first").Should(Equal(full))
		renew(h)

		reserved := func(name string) *runtimev1alpha1.MachineInstance {
			inst := &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelCell: testCell, runtimev1alpha1.LabelMachineUID: "m-" + name}},
				Spec: runtimev1alpha1.MachineInstanceSpec{
					MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
					Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: runtimev1alpha1.PowerOn,
					Class:      runtimev1alpha1.InstanceClass{Name: "c-1", Resources: resources("1", "1Gi")},
					CellRef:    &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
					Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}},
					Reservation: &runtimev1alpha1.InstanceReservation{Interfaces: []runtimev1alpha1.ReservedInterface{{Name: "eth0",
						PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}, DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}}}},
				},
			}
			Expect(pool.Create(ctx, inst)).To(Succeed())
			return inst
		}
		early := reserved("early")
		Eventually(hostOf).WithArguments("early").Should(Equal(h), "the host with a free NIC slot")
		Expect(pool.Get(ctx, key("early"), early)).To(Succeed())
		Expect(early.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		By("the place being given up: no computelet has to let go of it, and there is none here")
		Expect(pool.Delete(ctx, early)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("early"), early).Should(Satisfy(apierrors.IsNotFound))

		web := reserved("web")
		Eventually(hostOf).WithArguments("web").Should(Equal(h), "its room and its slot are free again")
		slot := []runtimev1alpha1.AllocationInterface{{Name: "eth0", Attachment: "web.eth0", Plugin: "evpn"}}
		Eventually(slotsOf).WithArguments(h, "web").Should(Equal(slot))

		By("another one finding the slots taken")
		reserved("second")
		Eventually(hostScheduledReason).WithArguments("second").Should(Equal(runtimev1alpha1.ReasonNoFit))

		By("the instance getting its grants: the slot is held until their copies are there")
		Eventually(func() error {
			if err := pool.Get(ctx, key("web"), web); err != nil {
				return err
			}
			web.Spec.Reservation = nil
			return pool.Update(ctx, web)
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(slotsOf(g, h, "web")).To(Equal(slot))
			g.Expect(hostOf("second")).To(BeEmpty())
		}).WithTimeout(2 * time.Second).Should(Succeed())
		newGrant(web, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(labelOf).WithArguments("web.eth0").Should(Equal(h))
	})

	It("reports InterfacesReserved=False/NoFit and labels nothing while the plugin is full, and reserves once it has room (§4.16)", func() {
		h := newHost("a", "4", "4Gi")
		advertise(h, runtimev1alpha1.NetworkPlugin{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true, Capacity: 1})
		renew(h)
		newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))

		appendNIC("web", "eth1")
		Eventually(func(g Gomega) {
			c := interfacesReserved(g, "web")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
			g.Expect(c.Message).To(ContainSubstring("eth1 (evpn)"))
		}).Should(Succeed())
		Consistently(labelOf).WithArguments("web.eth1").WithTimeout(2*time.Second).Should(BeEmpty(), "no label without a slot")
		Expect(hostOf("web")).To(Equal(h), "the instance runs on without the NIC")

		By("the plugin gaining room")
		advertise(h, runtimev1alpha1.NetworkPlugin{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true, Capacity: 2})
		Eventually(func(g Gomega) {
			c := interfacesReserved(g, "web")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(labelOf("web.eth1")).To(Equal(h))
		}).Should(Succeed())
	})

	It("reserves no NIC slot on a record over its capacity in another dimension (§4.15 N2, §4.16)", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		newGrant(newInstance("web", "2", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))

		By("the host's cpu shrinking below what is allocated: the record is Overcommitted")
		setCPU := func(cpu string) {
			Eventually(func() error {
				host := &runtimev1alpha1.Host{}
				if err := pool.Get(ctx, client.ObjectKey{Name: h}, host); err != nil {
					return err
				}
				host.Spec.Resources = resources(cpu, "2Gi")
				return pool.Update(ctx, host)
			}).Should(Succeed())
		}
		setCPU("1")
		Eventually(func(g Gomega) {
			rec := &runtimev1alpha1.HostAllocation{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
			g.Expect(rec.Spec.Capacity.CPU.String()).To(Equal("1"))
		}).Should(Succeed())

		appendNIC("web", "eth1")
		Eventually(func(g Gomega) {
			c := interfacesReserved(g, "web")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
		}).Should(Succeed())
		Consistently(labelOf).WithArguments("web.eth1").WithTimeout(2 * time.Second).Should(BeEmpty())

		By("the cpu restored")
		setCPU("2")
		Eventually(labelOf).WithArguments("web.eth1").Should(Equal(h))
	})

	It("labels a grant copy delivered after the binding, and none another instance controls (§4.4)", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		inst := newInstance("web", "1", "1Gi")
		newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))

		By("a second grant copy, delivered later")
		withVolume(inst, "root", "web.root")
		late := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.root", OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "v"}, InstanceName: inst.Name, InstanceUID: inst.UID,
				Volume: "root", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
		Expect(pool.Create(ctx, late)).To(Succeed())
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key(late.Name), va)).To(Succeed())
			g.Expect(va.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, h))
			g.Expect(va.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "held for its host in the same write")
		}).Should(Succeed())

		By("a copy that names the instance but is controlled by another UID")
		stray := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.eth1", OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: "an-earlier-incarnation", Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: "eth1", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
		Expect(pool.Create(ctx, stray)).To(Succeed())
		Consistently(labelOf).WithArguments(stray.Name).WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	// holdOn adds (on) or drops the computelet's finalizer on obj (an
	// instance or a grant copy, read again by its key), as the computelet
	// does: an apply of its own, a JSON patch to drop it. It returns its
	// failure, so a function late runs can use it.
	holdOn := func(obj client.Object, on bool) error {
		obj = obj.DeepCopyObject().(client.Object)
		if err := pool.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			return err
		}
		if !on {
			return applyutil.DropFinalizer(ctx, pool, pool, obj, runtimev1alpha1.FinalizerComputelet)
		}
		return cellEnv.Hold(ctx, pool, testenv.Scheme(), obj)
	}
	// hold is holdOn for grant copy name, asserting.
	hold := func(name string, on bool) {
		Expect(holdOn(&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}}, on)).To(Succeed())
	}
	// reject reports, as host's computelet does, that it cannot fit name, and
	// lets go of the instance.
	reject := func(name, host string) {
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		status := runtimeac.MachineInstanceStatus().WithHost(host).WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonNoFit).
			WithMessage("no room").WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()))
		Expect(pool.Status().Apply(ctx, runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).WithStatus(status),
			client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		letGo(name)
	}

	It("never labels a grant copy for a binding a stale cache still shows (the binding invariant)", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		na := newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(h))
		stale := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web"), stale)).To(Succeed())

		By("the host rejecting it; the only host it had, so it stays unbound")
		reject("web", h)
		Eventually(hostOf).WithArguments("web").Should(BeEmpty())
		Expect(labelOf(na.Name)).To(BeEmpty())

		By("a reconcile whose cache still shows the old binding")
		r := &hostscheduler.Reconciler{Client: staleInstanceClient{Client: pool, inst: stale}, APIReader: pool,
			LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: cellconfig.NewReader(pool).Get}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
		Expect(err).NotTo(HaveOccurred())
		Consistently(labelOf).WithArguments(na.Name).WithTimeout(time.Second).Should(BeEmpty(),
			"a label is set only while its owner is bound to that host")
	})

	It("lets go of a volume grant copy whose instance went while it was labelled, and of no other", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		inst := newInstance("web", "1", "1Gi")
		newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
		withVolume(inst, "root", "root")
		volume := func(name string) *runtimev1alpha1.VolumeAttachment {
			va := &runtimev1alpha1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, OwnerReferences: []metav1.OwnerReference{{
					APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
				}}},
				Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "v"}, InstanceName: inst.Name, InstanceUID: inst.UID,
					Volume: name, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
			}
			Expect(pool.Create(ctx, va)).To(Succeed())
			return va
		}
		held := func(va *runtimev1alpha1.VolumeAttachment) func(Gomega) bool {
			return func(g Gomega) bool {
				got := &runtimev1alpha1.VolumeAttachment{}
				g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(va), got)).To(Succeed())
				return slices.Contains(got.Finalizers, runtimev1alpha1.FinalizerComputelet)
			}
		}
		root := volume("root")
		Eventually(held(root)).Should(BeTrue())
		Consistently(held(root)).WithTimeout(time.Second).Should(BeTrue(), "its instance is there: only its host lets go of it")

		By("the instance's host letting go of it, and the instance going, before the label's write lands")
		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(held(root)).Should(BeFalse())
	})

	It("rebinds a rejected instance only once no hold remains on it or its grant copies (§4.4 Released)", func() {
		a, b := newHost("a", "2", "2Gi"), newHost("b", "2", "2Gi")
		renew(a)
		renew(b)
		na := newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").ShouldNot(BeEmpty())
		first := hostOf("web")
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(first))

		hold(na.Name, true)
		reject("web", first)
		Consistently(hostOf).WithArguments("web").WithTimeout(2*time.Second).Should(Equal(first), "a grant copy still held")
		Expect(labelOf(na.Name)).To(Equal(first), "a held grant copy stays discoverable to its holder")

		hold(na.Name, false)
		second := a
		if first == a {
			second = b
		}
		Eventually(hostOf).WithArguments("web").Should(Equal(second))
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(second))
	})

	It("takes back a binding whose fields another manager co-owns: the removals are explicit (§4.2 field ownership)", func() {
		a := newHost("a", "2", "2Gi")
		renew(a)
		na := newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(a))
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(a))

		By("another manager applying the very same hostRef and host labels, so it co-owns them")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
		Expect(pool.Apply(ctx, runtimeac.MachineInstance("web", ns.Name).WithUID(inst.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: a}).
			WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(a).WithUID(inst.Spec.HostRef.UID).WithGeneration(inst.Spec.HostRef.Generation))),
			client.FieldOwner("intruder"))).To(Succeed())
		Expect(pool.Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: a}), client.FieldOwner("intruder"))).To(Succeed())

		reject("web", a)
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).To(BeNil())
			g.Expect(inst.Labels).NotTo(HaveKey(runtimev1alpha1.LabelHost))
		}).Should(Succeed())
		Expect(labelOf(na.Name)).To(BeEmpty())
	})

	// Pending since B7.4b.8: the hold this spec commits late, while the
	// copy is Releasing, is one only its hypervisor may add, and only while
	// Bound (F-add, cell allocation and fencing design §4.5); a hold admitted
	// before Releasing that commits after it needs the admission pause hook
	// (B7.4c.1), which re-covers this race.
	PIt("does not rebind when a hold commits between its check and its write: the precondition fails (§4.4, §8.2)", func() {
		a, b := newHost("a", "2", "2Gi"), newHost("b", "2", "2Gi")
		renew(a)
		renew(b)
		na := newGrant(newInstance("web", "1", "1Gi"), 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").ShouldNot(BeEmpty())
		first := hostOf("web")
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(first))

		By("a hold, admitted before Releasing, that commits after the takeback read the copies")
		late.after(afterGrants, ns.Name, func(*runtimev1alpha1.MachineInstance) (bool, error) { return true, holdOn(na, true) })
		reject("web", first)
		Consistently(hostOf).WithArguments("web").WithTimeout(3*time.Second).Should(Equal(first), "no rebind while the hold exists")
		Expect(labelOf(na.Name)).To(Equal(first))
		Expect(late.failures()).To(BeEmpty())

		By("the host releasing it")
		hold(na.Name, false)
		Eventually(hostOf).WithArguments("web").ShouldNot(Equal(first))
	})

	// Pending since B7.4b.8: the hold this spec commits late, while the
	// copy is Releasing, is one only its hypervisor may add, and only while
	// Bound (F-add, cell allocation and fencing design §4.5); a hold admitted
	// before Releasing that commits after it needs the admission pause hook
	// (B7.4c.1), which re-covers this race.
	PIt("does not rebind when a hold commits on a grant copy the binding never labelled (§4.4)", func() {
		a, b := newHost("a", "2", "2Gi"), newHost("b", "2", "2Gi")
		renew(a)
		renew(b)
		inst := newInstance("web", "1", "1Gi")
		na := newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").ShouldNot(BeEmpty())
		first := hostOf("web")
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(first))

		By("the computelet holding the instance while it releases it")
		Expect(holdOn(inst, true)).To(Succeed())
		reject("web", first)

		By("a grant copy delivered after the rejection: the binding is not Bound, so it is never labelled")
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.root", OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "v"}, InstanceName: inst.Name, InstanceUID: inst.UID,
				Volume: "root", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
		Expect(pool.Create(ctx, va)).To(Succeed())
		vaLabel := func() string {
			got := &runtimev1alpha1.VolumeAttachment{}
			Expect(pool.Get(ctx, key(va.Name), got)).To(Succeed())
			return got.Labels[runtimev1alpha1.LabelHost]
		}
		Consistently(vaLabel).WithTimeout(time.Second).Should(BeEmpty())

		By("a hold on it that commits after the takeback that finds nothing held read the copies")
		late.after(afterGrants, ns.Name, func(read *runtimev1alpha1.MachineInstance) (bool, error) {
			if read == nil || slices.Contains(read.Finalizers, runtimev1alpha1.FinalizerComputelet) {
				return false, nil // that takeback sees the instance's hold: not yet
			}
			return true, holdOn(va, true)
		})
		Expect(holdOn(inst, false)).To(Succeed())
		Consistently(hostOf).WithArguments("web").WithTimeout(3*time.Second).Should(Equal(first), "no rebind while the hold exists")
		Expect(late.failures()).To(BeEmpty())

		By("the host releasing it")
		Expect(holdOn(va, false)).To(Succeed())
		Eventually(hostOf).WithArguments("web").ShouldNot(Equal(first))
	})

	// Pending since B7.4b.8: the hold this spec commits late, while the
	// copy is Releasing, is one only its hypervisor may add, and only while
	// Bound (F-add, cell allocation and fencing design §4.5); a hold admitted
	// before Releasing that commits after it needs the admission pause hook
	// (B7.4c.1), which re-covers this race.
	PIt("does not rebind when a hold on the instance commits between its read and the unbind (§4.4)", func() {
		a, b := newHost("a", "2", "2Gi"), newHost("b", "2", "2Gi")
		renew(a)
		renew(b)
		inst := newInstance("web", "1", "1Gi")
		na := newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").ShouldNot(BeEmpty())
		first := hostOf("web")
		Eventually(labelOf).WithArguments(na.Name).Should(Equal(first))

		By("a hold on the instance that commits right after the takeback read it")
		late.after(afterInstance, ns.Name, func(read *runtimev1alpha1.MachineInstance) (bool, error) {
			if read == nil || !hostscheduler.Rejected(read) {
				return false, nil
			}
			return true, holdOn(read, true)
		})
		reject("web", first)
		Consistently(hostOf).WithArguments("web").WithTimeout(3*time.Second).Should(Equal(first), "no rebind while the hold exists")
		Expect(late.failures()).To(BeEmpty())

		By("the host releasing it")
		Expect(holdOn(inst, false)).To(Succeed())
		Eventually(hostOf).WithArguments("web").ShouldNot(Equal(first))
	})

	It("never takes back the binding of an instance being deleted, even when its cache does not show it (§4.4)", func() {
		h := newHost("a", "2", "2Gi")
		renew(h)
		inst := newInstance("web", "1", "1Gi")
		newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
		Eventually(func() error {
			if err := pool.Get(ctx, key("web"), inst); err != nil {
				return err
			}
			inst.Finalizers = append(inst.Finalizers, "test.ectobase.dev/hold")
			return pool.Update(ctx, inst)
		}).Should(Succeed())
		DeferCleanup(func() {
			Eventually(func(g Gomega) {
				cur := &runtimev1alpha1.MachineInstance{}
				if err := pool.Get(ctx, key("web"), cur); err != nil {
					return
				}
				cur.Finalizers = nil
				g.Expect(pool.Update(ctx, cur)).To(Succeed())
			}).Should(Succeed())
		})
		// Deleted before it is rejected: a rejection first would let the
		// suite's own scheduler take the binding back before the deletion.
		Expect(pool.Delete(ctx, inst)).To(Succeed())
		reject("web", h)

		r := &hostscheduler.Reconciler{Client: deletionHidingClient{pool}, APIReader: pool, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config: cellconfig.NewReader(pool).Get}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
		Expect(err).NotTo(HaveOccurred())
		Expect(hostOf("web")).To(Equal(h), "a deleting instance is never unbound")
	})

	It("never takes back a binding whose holds a forced release dropped (§4.4 forced release)", func() {
		h := newHost("lost", "2", "2Gi")
		renew(h)
		inst := newInstance("web", "1", "1Gi")
		newGrant(inst, 1, runtimev1alpha1.GrantPhaseReady)
		Eventually(hostOf).WithArguments("web").Should(Equal(h))
		// A volume, as the hold on a network grant stays when its Host is deleted.
		withVolume(inst, "root", "web.root")
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.root", OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "v"}, InstanceName: inst.Name, InstanceUID: inst.UID,
				Volume: "root", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
		Expect(pool.Create(ctx, va)).To(Succeed())
		volume := func(g Gomega) *runtimev1alpha1.VolumeAttachment {
			got := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key(va.Name), got)).To(Succeed())
			return got
		}
		Eventually(func(g Gomega) {
			got := volume(g)
			g.Expect(got.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, h))
			g.Expect(got.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "held for its host in the same write")
		}).Should(Succeed())

		By("the operator deleting the Host, and the hostwatch dropping the computelet's holds")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		Expect(holdOn(va, false)).To(Succeed())
		letGo("web")
		Consistently(hostOf).WithArguments("web").WithTimeout(2 * time.Second).Should(Equal(h))
		Expect(volume(Default).Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, h))
	})
})

// hostRefHidingClient lists instances as a cache that has not caught up with
// their bindings would: without spec.hostRef.
type hostRefHidingClient struct{ client.Client }

func (c hostRefHidingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if l, ok := list.(*runtimev1alpha1.MachineInstanceList); ok {
		for i := range l.Items {
			l.Items[i].Spec.HostRef = nil
		}
	}
	return nil
}

// applyCountingClient counts the applies to objects, not to their status.
type applyCountingClient struct {
	client.Client
	n int
}

func (c *applyCountingClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	c.n++
	return c.Client.Apply(ctx, obj, opts...)
}

// deletionHidingClient reads instances as a cache that has not caught up
// with their deletion would: without a deletion timestamp.
type deletionHidingClient struct{ client.Client }

func (c deletionHidingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if inst, ok := obj.(*runtimev1alpha1.MachineInstance); ok {
		inst.DeletionTimestamp = nil
	}
	return nil
}

// staleInstanceClient reads inst for its key, as a cache that has not
// caught up with what happened to it since would.
type staleInstanceClient struct {
	client.Client
	inst *runtimev1alpha1.MachineInstance
}

func (c staleInstanceClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if i, ok := obj.(*runtimev1alpha1.MachineInstance); ok && key == client.ObjectKeyFromObject(c.inst) {
		c.inst.DeepCopyInto(i)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// writeLog records the scheduler's writes, as "<verb> <resource>/<name>",
// and answers a write whose entry in fail names it with that error, once.
type writeLog struct {
	client.Client
	mu     sync.Mutex
	writes []string
	fail   map[string]error
}

func (w *writeLog) record(verb, resource, name string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := verb + " " + resource + "/" + name
	w.writes = append(w.writes, k)
	if err, ok := w.fail[k]; ok {
		delete(w.fail, k)
		return err
	}
	return nil
}

func (w *writeLog) log() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.writes)
}

func resourceOf(obj any) string {
	switch obj.(type) {
	case *runtimev1alpha1.HostAllocation:
		return "hostallocations"
	case *runtimev1alpha1.MachineInstance, *runtimeac.MachineInstanceApplyConfiguration:
		return "machineinstances"
	case *runtimev1alpha1.NetworkAttachment, *runtimeac.NetworkAttachmentApplyConfiguration:
		return "networkattachments"
	case *runtimev1alpha1.VolumeAttachment, *runtimeac.VolumeAttachmentApplyConfiguration:
		return "volumeattachments"
	}
	return fmt.Sprintf("%T", obj)
}

func applyName(obj runtime.ApplyConfiguration) string {
	if o, ok := obj.(interface{ GetName() *string }); ok && o.GetName() != nil {
		return *o.GetName()
	}
	return ""
}

func (w *writeLog) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := w.record("update", resourceOf(obj), obj.GetName()); err != nil {
		return err
	}
	return w.Client.Update(ctx, obj, opts...)
}

func (w *writeLog) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	if err := w.record("apply", resourceOf(obj), applyName(obj)); err != nil {
		return err
	}
	return w.Client.Apply(ctx, obj, opts...)
}

func (w *writeLog) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if err := w.record("patch", resourceOf(obj), obj.GetName()); err != nil {
		return err
	}
	return w.Client.Patch(ctx, obj, patch, opts...)
}

func (w *writeLog) Status() client.SubResourceWriter {
	return statusLog{w: w, SubResourceWriter: w.Client.Status()}
}

type statusLog struct {
	client.SubResourceWriter
	w *writeLog
}

func (s statusLog) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	if err := s.w.record("status", resourceOf(obj), applyName(obj)); err != nil {
		return err
	}
	return s.SubResourceWriter.Apply(ctx, obj, opts...)
}
