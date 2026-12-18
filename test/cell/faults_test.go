// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"net/http"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	runtimev1alpha1client "github.com/ectobase/ectobase/client-go/clientset/versioned/typed/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// watchList opens a watch-list of host's grant copies in ns, as an
// informer does: initial events, then changes, never a resume.
func watchList(ctx context.Context, c *testenv.Cell, host, ns string) watch.Interface {
	GinkgoHelper()
	w, err := versioned.NewForConfigOrDie(c.HostConfig(host)).RuntimeV1alpha1().NetworkAttachments(ns).Watch(ctx, metav1.ListOptions{
		LabelSelector: hostSel + host, SendInitialEvents: ptr.To(true), AllowWatchBookmarks: true,
		ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan,
	})
	Expect(err).NotTo(HaveOccurred())
	return w
}

// changes reads w for d without stopping it: its events other than
// bookmarks, and whether it closed.
func changes(w watch.Interface, d time.Duration) ([]watch.Event, bool) {
	var evs []watch.Event
	t := time.After(d)
	for {
		select {
		case ev, ok := <-w.ResultChan():
			if !ok {
				return evs, true
			}
			if ev.Type != watch.Bookmark {
				evs = append(evs, ev)
			}
		case <-t:
			return evs, false
		}
	}
}

func names(evs []watch.Event) []string {
	var out []string
	for _, ev := range evs {
		if na, ok := ev.Object.(*runtimev1alpha1.NetworkAttachment); ok {
			out = append(out, string(ev.Type)+" "+na.Name)
		} else {
			out = append(out, string(ev.Type))
		}
	}
	return out
}

func cellAdmin(c *testenv.Cell) client.Client {
	GinkgoHelper()
	a, err := client.New(c.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	return a
}

var _ = Describe("a cell whose revocation watch has not synced", Ordered, func() {
	var slow *testenv.Cell
	BeforeAll(func() {
		slow = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_SYNC_DELAY=4s"), testenv.NotWaitingForReady())
	})

	It("answers anonymous /readyz with an error (500), then 200 (§8.2)", func() {
		code, err := testenv.HTTPStatus(slow.AnonymousConfig(), http.MethodGet, "/readyz")
		Expect(err).NotTo(HaveOccurred())
		// The generic apiserver answers a failed readiness check 500, not
		// 503: a probe fails on either.
		Expect(code).To(Equal(http.StatusInternalServerError))
		Eventually(func() int {
			code, _ := testenv.HTTPStatus(slow.AnonymousConfig(), http.MethodGet, "/readyz")
			return code
		}).WithTimeout(30 * time.Second).Should(Equal(http.StatusOK))
	})
})

var _ = Describe("a cell whose revocation watch is late", Ordered, func() {
	var (
		delayed *testenv.Cell
		adm     client.Client
	)
	BeforeAll(func() {
		delayed = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_REVOCATION_DELAY=3s"))
		adm = cellAdmin(delayed)
	})

	It("discloses no grant to a host it is not bound to while the revocation is late (§8.2)", func(ctx SpecContext) {
		ns := "ecto-" + uuidShort()
		inst := bindInstanceIn(ctx, adm, ns, "web.e1", "a")
		grantForIn(ctx, adm, inst, "a", "eth0")
		w := watchList(ctx, delayed, "a", ns)
		defer w.Stop()
		// Nothing leaves before the late revocation watch reaches it (the
		// fence, spec §10a.2): the initial event comes about 3 s late.
		evs, closed := changes(w, 6*time.Second)
		Expect(closed).To(BeFalse())
		Expect(names(evs)).To(ConsistOf("ADDED web.e1.eth0"))

		bindInstanceIn(ctx, adm, ns, "web.e1", "b") // the grant is unchanged
		a := versioned.NewForConfigOrDie(delayed.HostConfig("a")).RuntimeV1alpha1().NetworkAttachments(ns)
		_, err := a.Get(ctx, "web.e1.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "Get during the delay: %v", err)
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(BeEmpty(), "List during the delay")
		evs, closed = changes(w, time.Second)
		Expect(evs).To(BeEmpty(), "no event during the delay")
		Expect(closed).To(BeFalse(), "the watch is still open during the delay")

		By("the revocation, once it comes, ends the watch")
		evs, closed = changes(w, 10*time.Second)
		Expect(closed).To(BeTrue())
		Expect(evs).To(BeEmpty())
	})
})

var _ = Describe("a cell whose owner reads fail", Ordered, func() {
	var (
		failing *testenv.Cell
		adm     client.Client
	)
	BeforeAll(func() {
		failing = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_FAIL_OWNER_READS=victim-"))
		adm = cellAdmin(failing)
	})

	It("withholds the grant, ends the watch and fails reads closed (§8.2)", func(ctx SpecContext) {
		ns := "ecto-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "victim-1", "a"), "a", "eth0")
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "ok-1", "a"), "a", "eth0")

		w := watchList(ctx, failing, "a", ns)
		defer w.Stop()
		evs, closed := changes(w, 10*time.Second)
		Expect(closed).To(BeTrue(), "the failed owner read ends the watch")
		Expect(names(evs)).NotTo(ContainElement(ContainSubstring("victim-1")), "nothing of the victim")
		GinkgoWriter.Printf("events before the watch ended: %v\n", names(evs))

		a := versioned.NewForConfigOrDie(failing.HostConfig("a")).RuntimeV1alpha1().NetworkAttachments(ns)
		_, err := a.Get(ctx, "victim-1.eth0", metav1.GetOptions{})
		Expect(apierrors.IsInternalError(err)).To(BeTrue(), "Get: %v", err)
		_, err = a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(apierrors.IsInternalError(err)).To(BeTrue(), "List: %v", err)
		_, err = a.Get(ctx, "ok-1.eth0", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "another owner's grant")
	})
})

// rvOf is an event's or object's resourceVersion as a number.
func rvOf(o client.Object) uint64 {
	GinkgoHelper()
	rv, err := strconv.ParseUint(o.GetResourceVersion(), 10, 64)
	Expect(err).NotTo(HaveOccurred())
	return rv
}

// Two replicas of one cell share its etcd; the late one applies its
// revocation watch 3 s behind etcd (cell-apiserver spec §10a.2, superseded
// block: resume unless revoked since, fenced on the revocation watch's
// progress).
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

	grants := func(c *testenv.Cell, ns string) runtimev1alpha1client.NetworkAttachmentInterface {
		return versioned.NewForConfigOrDie(c.HostConfig("a")).RuntimeV1alpha1().NetworkAttachments(ns)
	}
	// moveOn changes another host's grant copy: the grant watch cache moves
	// past the rebind, and a bookmark it sends names a later revision.
	moveOn := func(ctx context.Context) {
		other := bindInstanceIn(ctx, adm, "ha-other-"+uuidShort(), "x.e1", "c")
		grantForIn(ctx, adm, other, "c", "eth0")
	}

	It("delivers nothing past a rebind before it has applied the rebind; a resume on the other replica is 410 (§10a.2 (i))", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		inst := bindInstanceIn(ctx, adm, ns, "web.e1", "a")
		grantForIn(ctx, adm, inst, "a", "eth0")
		stays := grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web.e2", "a"), "a", "eth0")
		list, err := grants(late, ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(HaveLen(2))

		// The watch cache may also send a bookmark 2 s before the timeout.
		w, err := grants(late, ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion,
			AllowWatchBookmarks: true, TimeoutSeconds: ptr.To[int64](4)})
		Expect(err).NotTo(HaveOccurred())
		defer w.Stop()
		rebound := bindInstanceIn(ctx, adm, ns, "web.e1", "b") // its grant is unchanged
		moveOn(ctx)
		// A change a still sees, after the rebind: delivered before the late
		// replica applied the rebind, it would carry the client past it, and a
		// resume elsewhere would keep web.e1.eth0 in the client's cache.
		stays.Annotations = map[string]string{"after": "rebind"}
		Expect(adm.Update(ctx, stays)).To(Succeed())

		last := list.ResourceVersion
		evs, closed := collect(w, 15*time.Second)
		for _, ev := range evs {
			GinkgoWriter.Printf("late replica sent %s at %s (rebind at %s)\n", ev.Type, ev.Object.(client.Object).GetResourceVersion(), rebound.ResourceVersion)
		}
		Expect(closed).To(BeTrue())
		for _, ev := range evs {
			o := ev.Object.(client.Object)
			Expect(rvOf(o)).To(BeNumerically("<", rvOf(rebound)), "the late replica delivered %s at %s, past the rebind at %s",
				ev.Type, o.GetResourceVersion(), rebound.ResourceVersion)
			last = o.GetResourceVersion()
		}

		By("resuming on the other replica from the last resourceVersion the late one sent")
		_, err = grants(normal, ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: last})
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
		list, err = grants(normal, ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(ConsistOf(HaveField("Name", "web.e2.eth0")), "the relist drops the stale grant")
	})

	It("answers a resume 410 once it has caught up with a rebind it had not applied yet (§10a.2 (ii))", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		inst := bindInstanceIn(ctx, adm, ns, "web.e1", "a")
		grantForIn(ctx, adm, inst, "a", "eth0")
		list, err := grants(normal, ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(HaveLen(1))

		bindInstanceIn(ctx, adm, ns, "web.e1", "b")
		start := time.Now()
		_, err = grants(late, ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
		Expect(time.Since(start)).To(BeNumerically(">", time.Second), "the late replica decided before it caught up")
	})

	It("lets a host resume on either replica when it lost nothing", func(ctx SpecContext) {
		ns := "ha-" + uuidShort()
		inst := bindInstanceIn(ctx, adm, ns, "web.e1", "a")
		grantForIn(ctx, adm, inst, "a", "eth0")
		list, err := grants(normal, ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		moveOn(ctx)
		for _, c := range []*testenv.Cell{normal, late} {
			w, err := grants(c, ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
			Expect(err).NotTo(HaveOccurred())
			w.Stop()
		}
	})
})
