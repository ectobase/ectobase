// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet_test

import (
	"context"
	"net"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A computelet session (cell allocation and fencing design §4.19): one
// process, one Host incarnation, its calls journaled.
var _ = Describe("computelet session", func() {
	ctx := context.Background()

	// run starts a computelet for h with opts' changes and returns Start's
	// answer, once it returns, and a stop.
	run := func(h *fakeHost, mutate ...func(*computelet.Options)) (<-chan error, func()) {
		opts := computelet.Options{HostName: h.name, Resources: resources("4", "8Gi"),
			MachineRuntime: h.machineConn, Plugins: []computelet.PluginEndpoint{{Endpoint: "evpn", Conn: h.networkConn}},
			ResyncInterval: time.Second, LeaseDuration: 4 * time.Second, CallTimeout: 2 * time.Second,
			StorageAddresses: []string{defaultStorageAddress},
			Config:           cell.HostConfig(h.name, net.ParseIP(defaultStorageAddress))}
		for _, m := range mutate {
			m(&opts)
		}
		p, err := computelet.New(opts)
		Expect(err).NotTo(HaveOccurred())
		pctx, cancel := context.WithCancel(ctx)
		// ended carries Start's answer to the spec; done closes when Start
		// returned, so stop also waits for a process the spec saw end.
		ended, done := make(chan error, 1), make(chan struct{})
		go func() { ended <- p.Start(pctx); close(done) }()
		return ended, func() { cancel(); Eventually(done).Should(BeClosed()) }
	}
	leaseOfHost := func(g Gomega, host string) *coordinationv1.Lease {
		l := &coordinationv1.Lease{}
		g.Expect(pool.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, l)).To(Succeed())
		return l
	}

	It("ends on a Host UID change: no ERI call after it, and the process exits for a new session", func() {
		h := newFakeHost()
		ended, stop := run(h)
		DeferCleanup(stop)
		var first string
		Eventually(func(g Gomega) {
			uid, s, ok := hostlease.Parse(*leaseOfHost(g, h.name).Spec.HolderIdentity)
			g.Expect(ok).To(BeTrue())
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(uid).To(Equal(host.UID))
			first = s
		}).Should(Succeed())

		By("the Host deleted: the computelet's next apply makes a new incarnation")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.name}})).To(Succeed())
		var err error
		Eventually(ended).WithTimeout(20 * time.Second).Should(Receive(&err))
		Expect(err).To(MatchError(computelet.ErrHostReplaced))
		calls := len(h.calls.all())
		Consistently(func() int { return len(h.calls.all()) }).WithTimeout(time.Second).Should(Equal(calls), "no ERI call once the session ended")

		By("a new process: a new session, for the new incarnation")
		_, stop2 := run(h)
		DeferCleanup(stop2)
		Eventually(func(g Gomega) {
			uid, s, _ := hostlease.Parse(*leaseOfHost(g, h.name).Spec.HolderIdentity)
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(uid).To(Equal(host.UID))
			g.Expect(s).NotTo(Equal(first))
		}).Should(Succeed())
	})

	// M5 contracts, 13.17.11: the cell refuses the renewal of a Lease that is marked
	// lost (hostlease.CauseLost). The host says which loss it has returned from, keeps
	// its generation, and renews again once the marker is gone.
	It("says that it has returned from the loss its Lease is marked with, and renews again", func() {
		h := newFakeHost()
		ended, stop := run(h)
		DeferCleanup(stop)
		hostOf := func(g Gomega) *runtimev1alpha1.Host {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			return host
		}
		var generation string
		Eventually(func(g Gomega) {
			host := hostOf(g)
			g.Expect(hostlease.Of(host.UID, leaseOfHost(g, h.name))).NotTo(BeNil())
			generation = host.Status.HostGeneration.Name
		}).Should(Succeed())

		By("the cell controller manager marking the Lease lost, conditional on the resourceVersion it read")
		manager, err := client.New(cell.Fenced(ctx, cell.ControllerManagerConfig(), policy.GroupCellControllerManager), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		var marked *coordinationv1.Lease
		Eventually(func(g Gomega) {
			marked = leaseOfHost(g, h.name)
			metav1.SetMetaDataAnnotation(&marked.ObjectMeta, runtimev1alpha1.AnnotationLost, hostlease.Marker(*marked.Spec.HolderIdentity, marked.ResourceVersion))
			g.Expect(manager.Update(ctx, marked)).To(Succeed(), "a renewal may come between: read again")
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			host := hostOf(g)
			g.Expect(hostlease.Returned(host.UID, host.Status.ReturnedFrom, marked)).To(BeTrue())
			g.Expect(host.Status.HostGeneration.Name).To(Equal(generation))
		}).WithTimeout(20 * time.Second).Should(Succeed())
		Expect(leaseOfHost(Default, h.name).Spec.RenewTime).To(Equal(marked.Spec.RenewTime), "nothing renews a marked Lease")

		By("the marker taken off")
		l := leaseOfHost(Default, h.name)
		delete(l.Annotations, runtimev1alpha1.AnnotationLost)
		Expect(manager.Update(ctx, l)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(leaseOfHost(g, h.name).Spec.RenewTime.Time).To(BeTemporally(">", marked.Spec.RenewTime.Time))
		}).WithTimeout(20 * time.Second).Should(Succeed())
		Expect(ended).NotTo(Receive(), "the session went on")
	})

	// M5 contracts, 13.17.10: a computelet that starts anew does not know yet what the
	// host still has, as its journal is not verified. That must not keep it from
	// finding out.
	It("takes another generation if the present one was ended while no computelet ran", func() {
		h := newFakeHost()
		dir := GinkgoT().TempDir()
		_, err := computelet.InitJournal(dir, "", "installer", "boot")
		Expect(err).NotTo(HaveOccurred())
		persistent := func(o *computelet.Options) { o.JournalDir = dir }
		host := &runtimev1alpha1.Host{}
		read := func(g Gomega) string {
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(host.Status.HostGeneration).NotTo(BeNil())
			return host.Status.HostGeneration.Name
		}
		_, stop := run(h, persistent)
		Eventually(func(g Gomega) {
			read(g)
			g.Expect(leaseOfHost(g, h.name).Annotations).To(HaveKey(runtimev1alpha1.AnnotationJournal))
		}).Should(Succeed())
		stop()

		ended := read(Default)
		host.Status.EndedHostGeneration = ended
		Expect(pool.Status().Update(ctx, host)).To(Succeed())
		_, stop = run(h, persistent)
		DeferCleanup(stop)
		Eventually(read).WithTimeout(20 * time.Second).ShouldNot(Equal(ended))
	})

	It("keeps a persistent journal: named on its Lease and in its inventory, and a lost one is never silently empty", func() {
		h := newFakeHost()
		dir := GinkgoT().TempDir()
		_, err := computelet.InitJournal(dir, "", "installer", "boot")
		Expect(err).NotTo(HaveOccurred())
		_, stop := run(h, func(o *computelet.Options) { o.JournalDir = dir })
		var annotation string
		Eventually(func(g Gomega) {
			annotation = leaseOfHost(g, h.name).Annotations[runtimev1alpha1.AnnotationJournal]
			g.Expect(annotation).To(MatchRegexp(`^[0-9a-f-]{36}/[0-9]+$`))
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(host.Status.Inventory).NotTo(BeNil())
			g.Expect(host.Status.Inventory.Journal).NotTo(BeNil())
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)).To(BeTrue())
		}).Should(Succeed())

		By("the next process verifies it against its Lease")
		stop()
		_, stop = run(h, func(o *computelet.Options) { o.JournalDir = dir })
		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)).To(BeTrue())
			g.Expect(leaseOfHost(g, h.name).Annotations[runtimev1alpha1.AnnotationJournal]).NotTo(Equal(annotation), "each session compacts: the generation rises")
		}).Should(Succeed())
		stop()

		By("the journal lost: JournalMissing, never an empty journal")
		_, stop = run(h, func(o *computelet.Options) { o.JournalDir = GinkgoT().TempDir() })
		DeferCleanup(stop)
		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(BeEquivalentTo("False"))
			g.Expect(c.Reason).To(Equal(computelet.ReasonJournalMissing))
		}).Should(Succeed())
	})
})
