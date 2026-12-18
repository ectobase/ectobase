// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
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
	cfg := c.AdminConfig()
	cfg.QPS = -1 // unthrottled, as the suite's admin
	a, err := client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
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
