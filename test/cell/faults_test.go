// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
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
		inst := bindInstanceIn(ctx, adm, ns, "web", "a")
		grantForIn(ctx, adm, inst, "a", "eth0")
		w := watchList(ctx, delayed, "a", ns)
		defer w.Stop()
		// Nothing leaves before the late revocation watch reaches it (the
		// fence, spec §10a.2): the initial event comes about 3 s late.
		evs, closed := changes(w, 6*time.Second)
		Expect(closed).To(BeFalse())
		Expect(names(evs)).To(ConsistOf("ADDED web.e2.eth0"))

		bindInstanceIn(ctx, adm, ns, "web", "b") // the grant is unchanged
		a := versioned.NewForConfigOrDie(delayed.HostConfig("a")).RuntimeV1alpha1().NetworkAttachments(ns)
		_, err := a.Get(ctx, "web.e2.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "Get during the delay: %v", err)
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(BeEmpty(), "List during the delay")
		// A GET and a LIST pass the barrier (B7.4b.15, design §4.20 T4): they
		// wait for the late revocation watch, so by their answers the
		// revocation has come.
		By("the revocation, once it comes, ends the watch, delivering nothing")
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
		_, err := a.Get(ctx, "victim-1.e2.eth0", metav1.GetOptions{})
		Expect(apierrors.IsInternalError(err)).To(BeTrue(), "Get: %v", err)
		_, err = a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(apierrors.IsInternalError(err)).To(BeTrue(), "List: %v", err)
		_, err = a.Get(ctx, "ok-1.e2.eth0", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "another owner's grant")
	})
})

// B7.4b review, I3: a write whose admission could not read what it decides
// on is answered 503 with Retry-After on the wire, which client-go
// retries, never a 403 a writer takes for a decision.
var _ = Describe("a cell whose admission reads fail", Ordered, func() {
	var failing *testenv.Cell
	BeforeAll(func() {
		failing = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_FAIL_ADMISSION_READS=failread-"))
	})

	It("answers 503 with Retry-After, and stores nothing", func(ctx SpecContext) {
		name := "failread-" + uuidShort()
		body, err := json.Marshal(map[string]any{"apiVersion": runtimev1alpha1.SchemeGroupVersion.String(), "kind": "HostAllocation",
			"metadata": map[string]any{"name": name},
			"spec": map[string]any{"hostUID": "u", "capacity": map[string]any{"cpu": "1", "memory": "1Gi", "hostResourceVersion": "1"},
				"quarantine": map[string]any{"reason": "InventoryPending", "inventoryNonce": "n"}}})
		Expect(err).NotTo(HaveOccurred())
		cfg := failing.AdminConfig()
		hc, err := rest.HTTPClientFor(cfg)
		Expect(err).NotTo(HaveOccurred())
		// A plain HTTP client: client-go would retry the 503 itself.
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Host+"/apis/runtime.ectobase.dev/v1alpha1/hostallocations", bytes.NewReader(body))
		Expect(err).NotTo(HaveOccurred())
		req.Header.Set("Content-Type", "application/json")
		resp, err := hc.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		Expect(resp.StatusCode).To(Equal(http.StatusServiceUnavailable), "%s", raw)
		Expect(resp.Header.Get("Retry-After")).To(Equal("1"))
		Expect(string(raw)).To(ContainSubstring("could not read host " + name))
		Expect(string(raw)).NotTo(ContainSubstring("injected"), "the cause stays in the server's log")
		got := &runtimev1alpha1.HostAllocation{}
		Expect(apierrors.IsNotFound(cellAdmin(failing).Get(ctx, client.ObjectKey{Name: name}, got))).To(BeTrue())
	})
})
