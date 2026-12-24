// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("host registration", func() {
	ctx := context.Background()

	leaseKey := func(host string) client.ObjectKey {
		return client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}
	}

	It("registers its Host Ready with its labels and its resources, and keeps renewing its Lease", func() {
		h := newFakeHost()
		stop := h.start()

		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(host.Labels).NotTo(HaveKey(runtimev1alpha1.LabelCell))
			g.Expect(host.Labels).To(HaveKeyWithValue("zone", "a"))
			g.Expect(host.Spec.Resources.Cpu().String()).To(Equal("4"))
			g.Expect(host.Spec.Resources.Memory().String()).To(Equal("8Gi"))
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.ObservedGeneration).To(Equal(host.Generation))
		}).Should(Succeed())

		lease := &coordinationv1.Lease{}
		Eventually(pool.Get).WithArguments(ctx, leaseKey(h.name), lease).Should(Succeed())
		Expect(*lease.Spec.LeaseDurationSeconds).To(Equal(int32(4)))
		// Held by the Host's incarnation and the computelet's session (cell
		// allocation and fencing design §4.21).
		host := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
		uid, session, ok := hostlease.Parse(*lease.Spec.HolderIdentity)
		Expect(ok).To(BeTrue(), *lease.Spec.HolderIdentity)
		Expect(uid).To(Equal(host.UID))
		By("a restarted computelet renews under a new session")
		stop()
		h.start()
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, leaseKey(h.name), lease)).To(Succeed())
			_, s, _ := hostlease.Parse(*lease.Spec.HolderIdentity)
			g.Expect(s).NotTo(Equal(session))
		}).Should(Succeed())
		first := lease.Spec.RenewTime.Time
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, leaseKey(h.name), lease)).To(Succeed())
			g.Expect(lease.Spec.RenewTime.After(first)).To(BeTrue())
		}).Should(Succeed())
	})

	// M5 contracts, 13.17.9.
	It("takes a generation before its first Lease, keeps it over a restart of the computelet, and takes another in another boot", func() {
		h := newFakeHost()
		generation := func(g Gomega) runtimev1alpha1.HostGeneration {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(host.Status.HostGeneration).NotTo(BeNil())
			return *host.Status.HostGeneration
		}
		sessionOf := func(g Gomega) string {
			lease := &coordinationv1.Lease{}
			g.Expect(pool.Get(ctx, leaseKey(h.name), lease)).To(Succeed())
			_, session, _ := hostlease.Parse(*lease.Spec.HolderIdentity)
			return session
		}
		boot := func(id string) func(*computelet.Options) { return func(o *computelet.Options) { o.BootID = id } }

		stop := h.start(boot("boot-1"))
		var session string
		Eventually(func(g Gomega) { session = sessionOf(g) }).Should(Succeed())
		first := generation(Default) // the cell refuses a Lease without one
		Expect(first.BootID).To(Equal("boot-1"))
		beats := func() { // the status is applied anew on every beat
			GinkgoHelper()
			Consistently(func(g Gomega) { g.Expect(generation(g).BootID).NotTo(BeEmpty()) }).WithTimeout(2 * time.Second).Should(Succeed())
		}
		beats()
		Expect(generation(Default)).To(Equal(first))

		By("another computelet in the same boot")
		stop()
		stop = h.start(boot("boot-1"))
		Eventually(sessionOf).ShouldNot(Equal(session))
		Expect(generation(Default)).To(Equal(first))
		session = sessionOf(Default)

		By("the host restarted")
		stop()
		h.start(boot("boot-2"))
		Eventually(sessionOf).ShouldNot(Equal(session))
		second := generation(Default)
		Expect(second.BootID).To(Equal("boot-2"))
		Expect(second.Name).NotTo(Equal(first.Name))
	})

	It("reports its machine runtime's readiness for its incarnation, declaring no exclusion guarantee (design §4.26)", func() {
		h := newFakeHost()
		h.start()
		host := &runtimev1alpha1.Host{}
		Eventually(pool.Get).WithArguments(ctx, client.ObjectKey{Name: h.name}, host).Should(Succeed())
		Eventually(func(g Gomega) {
			r := &runtimev1alpha1.HostProviderStatus{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host.UID, runtimev1alpha1.ProviderMachineRuntime, host.UID)}, r)).To(Succeed())
			g.Expect(r.Spec.HostRef).To(Equal(runtimev1alpha1.HostReference{Name: h.name, UID: host.UID, Generation: host.Status.HostGeneration.Name}))
			g.Expect(r.Status.ObservedHostUID).To(Equal(host.UID))
			g.Expect(r.Status.ObservedGeneration).To(Equal(r.Generation))
			g.Expect(r.Status.ExclusionGuarantee).To(Equal(runtimev1alpha1.ExclusionNotProvided))
			g.Expect(meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(BeTrue())
			g.Expect(meta.FindStatusCondition(r.Status.Conditions, runtimev1alpha1.ConditionFenceIntegrityHealthy)).To(BeNil(), "no exclusion, no integrity to report")
		}).Should(Succeed())
	})

	It("reports its configured storage addresses on its Host, beside Ready, and follows a change", func() {
		h := newFakeHost()
		stop := h.start(func(o *computelet.Options) { o.StorageAddresses = []string{"10.0.0.1", "fd00:10::1"} })

		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(host.Status.Addresses).To(Equal([]string{"10.0.0.1", "fd00:10::1"}))
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
		}).Should(Succeed())

		By("restarting the computelet with another storage address")
		stop()
		h.start(func(o *computelet.Options) { o.StorageAddresses = []string{"10.0.0.2"} })
		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(host.Status.Addresses).To(Equal([]string{"10.0.0.2"}))
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
		}).Should(Succeed())
	})

	It("keeps its Host Ready=False and renews no Lease while an endpoint fails its contract check", func() {
		h := newFakeHost(func(h *fakeHost) { h.machines.Services = nil })
		h.start()

		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonEndpointsUnavailable))
			g.Expect(c.Message).To(ContainSubstring("MachineRuntime"))
		}).Should(Succeed())
		Consistently(func() bool {
			return apierrors.IsNotFound(pool.Get(ctx, leaseKey(h.name), &coordinationv1.Lease{}))
		}).WithTimeout(3 * time.Second).Should(BeTrue())
	})

	It("stays Ready, its Lease renewed, while its VolumePlugin fails its check, which VolumePluginsReady says", func() {
		h := newFakeHost(func(h *fakeHost) { h.volumePlugin.Services = nil })
		h.start()

		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionVolumePluginsReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPluginUnavailable))
			g.Expect(c.Message).To(ContainSubstring("socket volumes"))
			g.Expect(host.Status.VolumePlugins).To(BeEmpty(), "it never said what it serves")
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			g.Expect(pool.Get(ctx, leaseKey(h.name), &coordinationv1.Lease{})).To(Succeed())
		}).Should(Succeed())
	})

	It("lists its VolumePlugin on its Host, ready with its drivers, and not ready once it goes down", func() {
		h := newFakeHost()
		h.start()
		listed := func(g Gomega) runtimev1alpha1.VolumePlugin {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			g.Expect(host.Status.VolumePlugins).To(HaveLen(1))
			return host.Status.VolumePlugins[0]
		}
		Eventually(func(g Gomega) {
			p := listed(g)
			g.Expect(p.Name).To(Equal("fake.ectobase.dev"))
			g.Expect(p.Drivers).To(Equal([]string{"fake"}))
			g.Expect(p.Ready).To(BeTrue())
		}).Should(Succeed())

		h.volumePlugin.SetIdentity(h.volumePlugin.Provider, nil)
		h.volumePlugin.Restart() // what a process answers GetInfo stands
		Eventually(func(g Gomega) {
			p := listed(g)
			g.Expect(p.Ready).To(BeFalse())
			g.Expect(p.Drivers).To(Equal([]string{"fake"}), "what it supports is not what it can do now")
		}).Should(Succeed())
	})

	It("labels its Host with its MachineRuntime's live migration and group, and follows a change at the next beat", func() {
		h := newFakeHost()
		h.start()
		labels := func(g Gomega) map[string]string {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			return host.Labels
		}
		Eventually(func(g Gomega) {
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelLiveMigration, "true"))
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, "fake"))
			g.Expect(labels(g)).NotTo(HaveKey(runtimev1alpha1.LabelCell))
		}).Should(Succeed())

		h.machines.SetMigrationGroup("rack-b")
		Eventually(func(g Gomega) {
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, "rack-b"))
		}).Should(Succeed())
		h.machines.SetMigrationGroup("")
		Eventually(func(g Gomega) { g.Expect(labels(g)).NotTo(HaveKey(runtimev1alpha1.LabelMigrationGroup)) }).Should(Succeed())
		Expect(labels(Default)).To(HaveKeyWithValue(runtimev1alpha1.LabelLiveMigration, "true"))

		h.machines.SetCapability(capability.LiveMigration, "")
		Eventually(func(g Gomega) { g.Expect(labels(g)).NotTo(HaveKey(runtimev1alpha1.LabelLiveMigration)) }).Should(Succeed())
		Expect(labels(Default)).NotTo(HaveKey(runtimev1alpha1.LabelCell))
	})

	It("removes a live-migration label a cell admin added while its MachineRuntime lacks the protocol, and keeps one it set itself (§4.24)", func() {
		h := newFakeHost()
		h.machines.SetCapability(capability.MigrationPausedReceive, "")
		h.start()
		labels := func(g Gomega) map[string]string {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			return host.Labels
		}
		Eventually(func(g Gomega) {
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, "fake"))
			g.Expect(labels(g)).NotTo(HaveKey(runtimev1alpha1.LabelLiveMigration))
		}).Should(Succeed())

		By("a cell admin labelling the host live-migration=true by hand")
		patch := fmt.Appendf(nil, `{"metadata":{"labels":{%q:"true"}}}`, runtimev1alpha1.LabelLiveMigration)
		Expect(pool.Patch(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.name}},
			client.RawPatch(types.MergePatchType, patch), client.FieldOwner("cell-admin"))).To(Succeed())
		Eventually(func(g Gomega) { g.Expect(labels(g)).NotTo(HaveKey(runtimev1alpha1.LabelLiveMigration)) }).Should(Succeed())

		By("the runtime gaining the protocol: the computelet labels it itself, and keeps the label")
		h.machines.SetCapability(capability.MigrationPausedReceive, "true")
		Eventually(func(g Gomega) { g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelLiveMigration, "true")) }).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelLiveMigration, "true")) }).
			WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("keeps its Host's migration labels while a check fails, and follows the runtime again once one passes", func() {
		h := newFakeHost()
		h.start()
		labels := func(g Gomega) map[string]string {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			return host.Labels
		}
		readyStatus := func(g Gomega) metav1.ConditionStatus {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			return c.Status
		}
		Eventually(func(g Gomega) {
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelLiveMigration, "true"))
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, "fake"))
			g.Expect(readyStatus(g)).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())

		By("failing the MachineRuntime's probe")
		h.calls.failWith(identityv1alpha1.Identity_Probe_FullMethodName, status.Error(codes.Unavailable, "injected"))
		Eventually(readyStatus).Should(Equal(metav1.ConditionFalse))
		Consistently(func(g Gomega) {
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelLiveMigration, "true"))
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, "fake"))
		}).WithTimeout(3*time.Second).Should(Succeed(), "a failed check says nothing of the capability: the last known labels stay")

		By("passing again, with a changed group")
		h.machines.SetMigrationGroup("rack-b")
		h.calls.failWith(identityv1alpha1.Identity_Probe_FullMethodName, nil)
		Eventually(func(g Gomega) {
			g.Expect(readyStatus(g)).To(Equal(metav1.ConditionTrue))
			g.Expect(labels(g)).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, "rack-b"))
		}).Should(Succeed())
	})

	It("lets a replacement started while its predecessor runs reconcile only once the predecessor is gone (host lock, §8.2)", func() {
		lockFile := filepath.Join(GinkgoT().TempDir(), "computelet.lock")
		first := newFakeHost()
		stopFirst := first.start(func(o *computelet.Options) { o.HostLockFile = lockFile })
		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: first.name}, host)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
		}).Should(Succeed())

		By("a replacement for the same host, on fakes of its own")
		second := newFakeHost()
		second.name = first.name
		// The heartbeat's first ERI calls are Identity's, which the fake
		// host's call log leaves out: count every call instead.
		seen := &anyCall{ClientConnInterface: second.machineConn}
		second.machineConn = seen
		second.start(func(o *computelet.Options) { o.HostLockFile = lockFile })
		Consistently(seen.n.Load).WithTimeout(3*time.Second).Should(BeZero(), "the replacement reconciles beside its predecessor")

		stopFirst()
		Eventually(seen.n.Load).Should(BeNumerically(">", 0))
	})
})

// anyCall counts every call through its connection, Identity's included.
type anyCall struct {
	grpc.ClientConnInterface
	n atomic.Int32
}

func (c *anyCall) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	c.n.Add(1)
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}
