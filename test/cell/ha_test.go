// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	runtimev1alpha1client "github.com/ectobase/ectobase/client-go/clientset/versioned/typed/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/informers/externalversions"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The HA watch design (cell-apiserver spec §10a.2, superseded block):
// watches resume unless revoked since, fenced on the revocation watch's
// progress, revocations from instance bindings alone.

func rvOf(o client.Object) uint64 {
	GinkgoHelper()
	rv, err := strconv.ParseUint(o.GetResourceVersion(), 10, 64)
	Expect(err).NotTo(HaveOccurred())
	return rv
}

func nas(c *testenv.Cell, host, ns string) runtimev1alpha1client.NetworkAttachmentInterface {
	return versioned.NewForConfigOrDie(c.HostConfig(host)).RuntimeV1alpha1().NetworkAttachments(ns)
}

func instances(c *testenv.Cell, host, ns string) runtimev1alpha1client.MachineInstanceInterface {
	return versioned.NewForConfigOrDie(c.HostConfig(host)).RuntimeV1alpha1().MachineInstances(ns)
}

// resumeNAs resumes host's watch of its grant copies in ns from rv.
func resumeNAs(ctx context.Context, c *testenv.Cell, host, ns, rv string) (watch.Interface, error) {
	return nas(c, host, ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + host, ResourceVersion: rv, AllowWatchBookmarks: true})
}

// retryable: a lagging or busy replica's answer, with Retry-After.
func retryable(err error) bool {
	_, delay := apierrors.SuggestsClientDelay(err)
	return (apierrors.IsServiceUnavailable(err) || apierrors.IsTooManyRequests(err)) && delay
}

func readyz(c *testenv.Cell) int {
	code, err := testenv.HTTPStatus(c.AnonymousConfig(), http.MethodGet, "/readyz")
	if err != nil {
		return 0
	}
	return code
}

// annotate sets annotation k=v on the grant copy, as an admin.
func annotate(ctx context.Context, adm client.Client, g *runtimev1alpha1.NetworkAttachment, k, v string) *runtimev1alpha1.NetworkAttachment {
	GinkgoHelper()
	cur := &runtimev1alpha1.NetworkAttachment{}
	Expect(adm.Get(ctx, client.ObjectKeyFromObject(g), cur)).To(Succeed())
	if cur.Annotations == nil {
		cur.Annotations = map[string]string{}
	}
	cur.Annotations[k] = v
	Expect(adm.Update(ctx, cur)).To(Succeed())
	return cur
}

// nextEvent reads w until an event other than a bookmark comes, or d passes.
func nextEvent(w watch.Interface, d time.Duration) (watch.Event, bool) {
	t := time.After(d)
	for {
		select {
		case ev, ok := <-w.ResultChan():
			if !ok {
				return watch.Event{}, false
			}
			if ev.Type != watch.Bookmark {
				return ev, true
			}
		case <-t:
			return watch.Event{}, false
		}
	}
}

// Two replicas of one cell share its etcd; the late one applies its
// revocation watch 3 s behind etcd.
var _ = Describe("two replicas of a cell, one of them late", Ordered, func() {
	var (
		normal, late *testenv.Cell
		adm          client.Client
	)
	BeforeAll(func() {
		normal = testenv.StartCell()
		late = normal.StartReplica(testenv.WithFaults("ECTOBASE_CELL_REVOCATION_DELAY=3s"))
		adm = cellAdmin(normal)
	})

	// moveOn changes another host's grant copy: the grant watch cache moves
	// past what happened before, and a bookmark it sends names a later
	// revision.
	moveOn := func(ctx context.Context) {
		other := bindInstanceIn(ctx, adm, "ha-other-"+uuidShort(), "x", "c")
		grantForIn(ctx, adm, other, "c", "eth0")
	}

	It("A1: a late replica delivers nothing, event or bookmark, at or past a revocation it has not applied, and ends the watch once it has", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
		stays := grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "db", "a"), "a", "eth0")
		list, err := nas(late, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(HaveLen(2))
		// The watch cache also sends a bookmark 2 s before the timeout.
		w, err := nas(late, "a", ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion,
			AllowWatchBookmarks: true, TimeoutSeconds: ptr.To[int64](4)})
		Expect(err).NotTo(HaveOccurred())
		defer w.Stop()

		rebound := bindInstanceIn(ctx, adm, ns, "web", "b") // its grant is unchanged
		moveOn(ctx)
		// A change a still sees, after the rebind: delivered before the late
		// replica applied the rebind, it would carry the client past it, and
		// a resume elsewhere would keep web.e2.eth0 in its cache.
		annotate(ctx, adm, stays, "after", "rebind")

		evs, closed := collect(w, 15*time.Second)
		Expect(closed).To(BeTrue(), "the watch ends once the late replica applies the revocation")
		for _, ev := range evs {
			o := ev.Object.(client.Object)
			GinkgoWriter.Printf("the late replica sent %s at %s (rebind at %s)\n", ev.Type, o.GetResourceVersion(), rebound.ResourceVersion)
			Expect(rvOf(o)).To(BeNumerically("<", rvOf(rebound)), "delivered %s at %s, past the rebind at %s",
				ev.Type, o.GetResourceVersion(), rebound.ResourceVersion)
		}
	})

	It("A2: a replica refuses a resume from the last revision delivered before a revocation, whichever replica delivered and whichever answers", func(ctx SpecContext) {
		for _, pair := range []struct {
			name                string
			delivered, resumeOn *testenv.Cell
		}{{"normal, then late", normal, late}, {"late, then normal", late, normal}} {
			By(pair.name)
			ns := "ha-" + uuidShort()
			g := grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
			list, err := nas(pair.delivered, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
			Expect(err).NotTo(HaveOccurred())
			w, err := resumeNAs(ctx, pair.delivered, "a", ns, list.ResourceVersion)
			Expect(err).NotTo(HaveOccurred())
			annotate(ctx, adm, g, "seen", "1")
			ev, ok := nextEvent(w, 10*time.Second)
			Expect(ok).To(BeTrue())
			last := ev.Object.(client.Object).GetResourceVersion()
			w.Stop()

			bindInstanceIn(ctx, adm, ns, "web", "b")
			start := time.Now()
			_, err = resumeNAs(ctx, pair.resumeOn, "a", ns, last)
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
			GinkgoWriter.Printf("%s: 410 after %v\n", pair.name, time.Since(start))
			list, err = nas(pair.resumeOn, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
			Expect(err).NotTo(HaveOccurred())
			Expect(list.Items).To(BeEmpty(), "the relist drops the grant")
		}
	})

	It("lets a host resume on either replica when it lost nothing", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
		list, err := nas(normal, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		moveOn(ctx)
		for _, c := range []*testenv.Cell{normal, late} {
			w, err := resumeNAs(ctx, c, "a", ns, list.ResourceVersion)
			Expect(err).NotTo(HaveOccurred())
			w.Stop()
		}
	})

	It("forwards a relabel followed at once by a deletion to the old host by its payload alone, on time or late", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		g := grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
		var ws []watch.Interface
		for _, c := range []*testenv.Cell{normal, late} {
			w := watchList(ctx, c, "a", ns)
			defer w.Stop()
			ev, ok := nextEvent(w, 10*time.Second)
			Expect(ok).To(BeTrue())
			Expect(ev.Type).To(Equal(watch.Added))
			ws = append(ws, w)
		}
		// The label goes, with a change a never had; the copy goes at once.
		patch := []byte(fmt.Sprintf(`{"metadata":{"labels":{%q:null},"annotations":{%q:null,"after":"relabel"}}}`, runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID))
		Expect(adm.Patch(ctx, g, client.RawPatch(types.MergePatchType, patch))).To(Succeed())
		Expect(testenv.ReleaseGrant(ctx, adm, g)).To(Succeed())

		for i, w := range ws {
			evs, closed := changes(w, 6*time.Second)
			Expect(closed).To(BeFalse(), "replica %d: the instance is still a's: no revocation", i)
			Expect(evs).To(HaveLen(1), "replica %d", i)
			Expect(evs[0].Type).To(Equal(watch.Deleted))
			na := evs[0].Object.(*runtimev1alpha1.NetworkAttachment)
			Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, "a"))
			Expect(na.Annotations).NotTo(HaveKey("after"), "replica %d disclosed the change after the relabel", i)
		}
	})

	It("forwards a deletion and never the re-creation under the same name for another host, on time or late", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		inst := bindInstanceIn(ctx, adm, ns, "web", "a")
		g := grantForIn(ctx, adm, inst, "a", "eth0")
		type pair struct{ inst, na watch.Interface }
		var ws []pair
		for _, c := range []*testenv.Cell{normal, late} {
			wi, err := instances(c, "a", ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
			Expect(err).NotTo(HaveOccurred())
			defer wi.Stop()
			wn, err := nas(c, "a", ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
			Expect(err).NotTo(HaveOccurred())
			defer wn.Stop()
			ws = append(ws, pair{wi, wn})
		}
		time.Sleep(4 * time.Second) // the late replica's initial events
		for _, p := range ws {
			changes(p.inst, 100*time.Millisecond)
			changes(p.na, 100*time.Millisecond)
		}

		Expect(testenv.ReleaseGrant(ctx, adm, g)).To(Succeed())
		Expect(adm.Delete(ctx, inst)).To(Succeed())
		again := bindInstanceIn(ctx, adm, ns, "web", "b")
		grantForIn(ctx, adm, again, "b", "eth0")

		for i, p := range ws {
			for _, w := range []watch.Interface{p.inst, p.na} {
				evs, closed := changes(w, 6*time.Second)
				Expect(closed).To(BeFalse(), "replica %d", i)
				// A grant is let go of first, by its provider and the cell's controllers.
				Expect(evs).NotTo(BeEmpty(), "replica %d", i)
				for k, ev := range evs {
					Expect(ev.Object.(client.Object).GetUID()).To(BeElementOf(inst.UID, g.UID), "replica %d: what is there no more, not what b has now", i)
					Expect(ev.Type == watch.Deleted).To(Equal(k == len(evs)-1), "replica %d: %v", i, names(evs))
				}
			}
		}
	})

	It("forwards the label removal of a takeback that crashed before its unbind, and revokes once the unbind comes", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		inst := bindInstanceIn(ctx, adm, ns, "web", "a")
		g := grantForIn(ctx, adm, inst, "a", "eth0")
		w := watchList(ctx, normal, "a", ns)
		defer w.Stop()
		_, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())

		By("the takeback removing the label, then crashing")
		patch := []byte(fmt.Sprintf(`{"metadata":{"labels":{%q:null},"annotations":{%q:null}}}`, runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID))
		Expect(adm.Patch(ctx, g, client.RawPatch(types.MergePatchType, patch))).To(Succeed())
		ev, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())
		Expect(ev.Type).To(Equal(watch.Deleted))
		between := ev.Object.(client.Object).GetResourceVersion()
		evs, closed := changes(w, time.Second)
		Expect(closed).To(BeFalse(), "a label removal alone is no revocation")
		Expect(evs).To(BeEmpty())

		By("the restarted host scheduler unbinding")
		bindInstanceIn(ctx, adm, ns, "web", "")
		_, closed = collect(w, 10*time.Second)
		Expect(closed).To(BeTrue())
		for _, c := range []*testenv.Cell{normal, late} {
			_, err := resumeNAs(ctx, c, "a", ns, between)
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
		}
	})
})

var _ = Describe("a restarted cell-apiserver", Ordered, func() {
	var (
		c   *testenv.Cell
		adm client.Client
	)
	BeforeAll(func() {
		c = testenv.StartCell()
		adm = cellAdmin(c)
	})

	It("refuses a resume from before its restart (its floor), and serves fresh watches and later resumes", func(ctx SpecContext) {
		ns := "restart-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
		before, err := nas(c, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())

		// Something changes after the client's revision: the restarted
		// replica's history (its floor) starts after it.
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "db", "a"), "a", "eth0")
		c.Restart()
		_, err = resumeNAs(ctx, c, "a", ns, before.ResourceVersion)
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)

		By("a client reconnecting to the fresh replica: a watch-list, then resumes")
		w := watchList(ctx, c, "a", ns)
		ev, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())
		Expect(ev.Type).To(Equal(watch.Added))
		w.Stop()
		after, err := nas(c, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		w, err = resumeNAs(ctx, c, "a", ns, after.ResourceVersion)
		Expect(err).NotTo(HaveOccurred())
		w.Stop()
	})
})

var _ = Describe("a cell whose revocation watch is interrupted across an etcd compaction", Ordered, func() {
	var (
		c   *testenv.Cell
		adm client.Client
	)
	BeforeAll(func() {
		c = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_INTERRUPT_REVOCATIONS_AFTER=8s", "ECTOBASE_CELL_INTERRUPT_FOR=12s",
			"ECTOBASE_CELL_LAG_BOUND=3s"))
		adm = cellAdmin(c)
	})

	It("answers retryably while it lags, degrades /readyz, then rebuilds: history below the new floor is 410", func(ctx SpecContext) {
		ns := "interrupt-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
		before, err := nas(c, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())

		By("the interruption: /readyz fails, a resume is retryable (never 410)")
		Eventually(readyz, 30*time.Second, 200*time.Millisecond).WithArguments(c).ShouldNot(Equal(http.StatusOK))
		moveOn := grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "db", "a"), "a", "eth0")
		_, err = resumeNAs(ctx, c, "a", ns, before.ResourceVersion)
		Expect(retryable(err)).To(BeTrue(), "%v", err)

		By("an etcd compaction while the revocation watch is down")
		etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{c.EtcdURL}, DialTimeout: 5 * time.Second})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = etcd.Close() }()
		_, err = etcd.Compact(ctx, int64(rvOf(moveOn)))
		Expect(err).NotTo(HaveOccurred())

		By("the rebuild: ready again, a new floor")
		Eventually(readyz, time.Minute, 200*time.Millisecond).WithArguments(c).Should(Equal(http.StatusOK))
		_, err = resumeNAs(ctx, c, "a", ns, before.ResourceVersion)
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
		w := watchList(ctx, c, "a", ns)
		evs, _ := changes(w, 3*time.Second)
		Expect(names(evs)).To(ConsistOf("ADDED web.e2.eth0", "ADDED db.e2.eth0"))
		w.Stop()
		after, err := nas(c, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		w, err = resumeNAs(ctx, c, "a", ns, after.ResourceVersion)
		Expect(err).NotTo(HaveOccurred())
		w.Stop()
	})
})

var _ = Describe("a cell whose revocation watch stalls for good", Ordered, func() {
	var (
		c   *testenv.Cell
		adm client.Client
	)
	BeforeAll(func() {
		c = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_STALL_REVOCATIONS_AFTER=6s", "ECTOBASE_CELL_LAG_BOUND=2s"))
		adm = cellAdmin(c)
	})

	It("degrades /readyz, refuses fence-needing hypervisor watches retryably, and ends open ones without delivering", func(ctx SpecContext) {
		ns := "stall-" + uuidShort()
		g := grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
		list, err := nas(c, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		w := watchList(ctx, c, "a", ns)
		defer w.Stop()
		_, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())

		// etcd moves on (here: an unrelated instance) while nothing is applied.
		Eventually(func() int {
			bindInstanceIn(ctx, adm, "stall-other-"+uuidShort(), "x", "c")
			return readyz(c)
		}, 30*time.Second, time.Second).ShouldNot(Equal(http.StatusOK))
		Consistently(readyz, 3*time.Second, 200*time.Millisecond).WithArguments(c).ShouldNot(Equal(http.StatusOK))
		_, err = resumeNAs(ctx, c, "a", ns, list.ResourceVersion)
		Expect(retryable(err)).To(BeTrue(), "a resume: %v", err)
		_, err = nas(c, "a", ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", SendInitialEvents: ptr.To(true),
			AllowWatchBookmarks: true, ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan})
		Expect(retryable(err)).To(BeTrue(), "a watch-list: %v", err)

		annotate(ctx, adm, g, "after", "stall")
		evs, closed := collect(w, 20*time.Second)
		Expect(closed).To(BeTrue(), "the open watch ends at its bounded fence")
		for _, ev := range evs {
			if na, ok := ev.Object.(*runtimev1alpha1.NetworkAttachment); ok {
				Expect(na.Annotations).NotTo(HaveKey("after"))
			}
		}
	})
})

var _ = Describe("a cell whose replicas are replaced one by one", Ordered, func() {
	var replicas []*testenv.Cell
	BeforeAll(func() {
		first := testenv.StartCell()
		replicas = []*testenv.Cell{first, first.StartReplica()}
	})

	It("leaves no host an authorization it lost while its replica restarted under its watches", func(ctx SpecContext) {
		for i, r := range replicas {
			adm := cellAdmin(replicas[1-i]) // the replica that stays
			ns := "rolling-" + uuidShort()
			grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web", "a"), "a", "eth0")
			f := externalversions.NewSharedInformerFactoryWithOptions(versioned.NewForConfigOrDie(r.HostConfig("a")), 0,
				externalversions.WithNamespace(ns),
				externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "a" }))
			inf := f.Runtime().V1alpha1().NetworkAttachments().Informer()
			ictx, cancel := context.WithCancel(ctx)
			f.Start(ictx.Done())
			Eventually(inf.GetStore().ListKeys).Should(ConsistOf(ns + "/web.e2.eth0"))

			By(fmt.Sprintf("replica %d restarting while a loses the instance", i))
			done := make(chan struct{})
			DeferCleanup(func() { <-done })
			go func() {
				defer GinkgoRecover()
				defer close(done)
				r.Restart()
			}()
			bindInstanceIn(ctx, adm, ns, "web", "b")
			<-done
			Eventually(inf.GetStore().ListKeys, time.Minute).Should(BeEmpty())
			Consistently(inf.GetStore().ListKeys, 2*time.Second).Should(BeEmpty())
			cancel()
		}
	})
})

var _ = Describe("a host's informer under churn", func() {
	It("sees its new bindings promptly while its own instances are deleted continuously: no growing lag", func(ctx SpecContext) {
		ns := "churn-" + uuidShort()
		var relists atomic.Int64
		cfg := cell.HostConfig("churn")
		cfg.QPS = -1
		cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
			return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Query().Get("sendInitialEvents") == "true" || (r.URL.Query().Get("watch") == "" && r.Method == http.MethodGet) {
					relists.Add(1)
				}
				return rt.RoundTrip(r)
			})
		}
		f := externalversions.NewSharedInformerFactoryWithOptions(versioned.NewForConfigOrDie(cfg), 0, externalversions.WithNamespace(ns),
			externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "churn" }))
		inf := f.Runtime().V1alpha1().MachineInstances().Informer()
		ictx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.Start(ictx.Done())
		Eventually(inf.HasSynced).Should(BeTrue())

		By("deleting the host's instances continuously in the background")
		// The loop stops on its own flag, and is waited for before the
		// informer's context is cancelled: its writes and their assertions
		// run on the spec's context, which nothing cancels under them.
		var wg sync.WaitGroup
		var stop atomic.Bool
		defer func() { stop.Store(true); wg.Wait() }() // also when a foreground assertion fails; before cancel
		wg.Add(1)
		go func() {
			defer GinkgoRecover()
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				inst := bindInstance(ctx, ns, fmt.Sprintf("bg%d", i), "churn")
				time.Sleep(50 * time.Millisecond)
				_ = admin.Delete(ctx, inst)
			}
		}()
		var lags []time.Duration
		for i := range 20 {
			name := fmt.Sprintf("fg%d", i)
			start := time.Now()
			inst := bindInstance(ctx, ns, name, "churn")
			Eventually(func() bool { _, ok, _ := inf.GetStore().GetByKey(ns + "/" + inst.Name); return ok }).
				WithTimeout(time.Minute).WithPolling(10 * time.Millisecond).Should(BeTrue())
			lags = append(lags, time.Since(start))
			Expect(admin.Delete(ctx, inst)).To(Succeed())
			time.Sleep(200 * time.Millisecond)
		}
		stop.Store(true)
		wg.Wait()
		cancel()
		GinkgoWriter.Printf("binding lags under churn: %v; relists: %d\n", lags, relists.Load())
		for i, l := range lags {
			Expect(l).To(BeNumerically("<", 2*time.Second), "binding %d", i)
		}
		Expect(relists.Load()).To(BeNumerically("<=", 2), "deletions cost no relist")
	})

	It("delivers busy grant updates promptly while the instance collection is idle: progress keeps advancing", func(ctx SpecContext) {
		ns := "idle-" + uuidShort()
		g := grantFor(ctx, bindInstance(ctx, ns, "web", "a"), "a", "eth0")
		w := watchList(ctx, cell, "a", ns)
		defer w.Stop()
		_, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())
		var lags []time.Duration
		for i := range 50 {
			start := time.Now()
			annotate(ctx, admin, g, "n", strconv.Itoa(i))
			ev, ok := nextEvent(w, 10*time.Second)
			Expect(ok).To(BeTrue(), "update %d", i)
			Expect(ev.Object.(*runtimev1alpha1.NetworkAttachment).Annotations).To(HaveKeyWithValue("n", strconv.Itoa(i)))
			lags = append(lags, time.Since(start))
		}
		var sum, worst time.Duration
		for _, l := range lags {
			sum += l
			worst = max(worst, l)
		}
		GinkgoWriter.Printf("grant update delivery: mean %v, worst %v\n", sum/time.Duration(len(lags)), worst)
		for _, l := range strings.Split(cell.Metrics(), "\n") {
			if strings.Contains(l, "ectobase_cell_boundary") && !strings.HasPrefix(l, "#") {
				GinkgoWriter.Println(l)
			}
		}
		Expect(worst).To(BeNumerically("<", time.Second))
	})
})
