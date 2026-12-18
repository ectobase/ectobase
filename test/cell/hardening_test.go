// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/client-go/informers/externalversions"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The HA review's hardening (plan B, Deviations, HA review): no watch loop
// on an event the boundary cannot decide, per-host bounds, a degraded
// replica sends its hosts elsewhere, no relist storm on etcd blips, and no
// internal error text in answers.

// replicaMetric sums the samples of name (with all of labels) on replica c.
func replicaMetric(c *testenv.Cell, name string, labels ...string) float64 {
	GinkgoHelper()
	return metric(c.Metrics(), name, labels...)
}

// countingConfig is host's config, unthrottled, counting its list and watch
// requests.
func countingConfig(c *testenv.Cell, host string, requests *atomic.Int64) *versioned.Clientset {
	cfg := c.HostConfig(host)
	cfg.QPS = -1
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && r.URL.Query().Get("labelSelector") != "" {
				requests.Add(1)
			}
			return rt.RoundTrip(r)
		})
	}
	return versioned.NewForConfigOrDie(cfg)
}

var _ = Describe("a cell whose owner reads fail, under a host's informer", Ordered, func() {
	var (
		failing *testenv.Cell
		adm     client.Client
	)
	BeforeAll(func() {
		failing = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_FAIL_OWNER_READS=victim-"))
		adm = cellAdmin(failing)
	})

	It("ends the watch with an in-stream 500, never a silent close the client resumes into again", func(ctx SpecContext) {
		ns := "loop-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "ok-1", "a"), "a", "eth0")
		w := watchList(ctx, failing, "a", ns)
		defer w.Stop()
		ev, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())
		Expect(ev.Type).To(Equal(watch.Added))

		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "victim-1", "a"), "a", "eth0")
		var last watch.Event
		evs, closed := collect(w, 10*time.Second)
		Expect(closed).To(BeTrue())
		for _, e := range evs {
			last = e
			if na, ok := e.Object.(*runtimev1alpha1.NetworkAttachment); ok {
				Expect(na.Name).NotTo(HavePrefix("victim-"))
			}
		}
		Expect(last.Type).To(Equal(watch.Error), "the watch ends with a status: %v", names(evs))
		status := last.Object.(*metav1.Status)
		Expect(status.Code).To(BeEquivalentTo(http.StatusInternalServerError))
		Expect(status.Message).NotTo(ContainSubstring("injected"), "no internal error text")
	})

	It("costs a host's informer a backed-off retry, not a tight loop", func(ctx SpecContext) {
		ns := "loop-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "ok-1", "a"), "a", "eth0")
		var requests atomic.Int64
		f := externalversions.NewSharedInformerFactoryWithOptions(countingConfig(failing, "a", &requests), 0, externalversions.WithNamespace(ns),
			externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "a" }))
		inf := f.Runtime().V1alpha1().NetworkAttachments().Informer()
		ictx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.Start(ictx.Done())
		Eventually(inf.GetStore().ListKeys).Should(ConsistOf(ns + "/ok-1.eth0"))

		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "victim-1", "a"), "a", "eth0")
		start := requests.Load()
		time.Sleep(15 * time.Second)
		n := requests.Load() - start
		GinkgoWriter.Printf("list and watch requests in 15 s with an undecidable grant: %d\n", n)
		Expect(n).To(BeNumerically("<=", 15), "the informer loops")
		Expect(inf.GetStore().ListKeys()).NotTo(ContainElement(ContainSubstring("victim-")))
	})
})

// listOnce lists host's grant copies in ns once: client-go would retry a
// 429 with Retry-After on its own.
func listOnce(ctx context.Context, c *testenv.Cell, host, ns string) error {
	return versioned.NewForConfigOrDie(c.HostConfig(host)).RuntimeV1alpha1().RESTClient().Get().MaxRetries(0).
		Namespace(ns).Resource("networkattachments").Param("labelSelector", hostSel+host).Do(ctx).Error()
}

var _ = Describe("a cell's per-host bounds", Ordered, func() {
	var (
		c   *testenv.Cell
		adm client.Client
	)
	BeforeAll(func() {
		c = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_MAX_WATCHES_PER_HOST=2", "ECTOBASE_CELL_MAX_RELISTS=2",
			"ECTOBASE_CELL_MAX_RELISTS_PER_HOST=1"))
		adm = cellAdmin(c)
	})

	It("caps a host's open watches of a resource (429), not another resource's or another host's", func(ctx SpecContext) {
		ns := "cap-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web.e1", "a"), "a", "eth0")
		list, err := nas(c, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		var open []watch.Interface
		defer func() {
			for _, w := range open {
				w.Stop()
			}
		}()
		for range 2 {
			w, err := resumeNAs(ctx, c, "a", ns, list.ResourceVersion)
			Expect(err).NotTo(HaveOccurred())
			open = append(open, w)
		}
		_, err = resumeNAs(ctx, c, "a", ns, list.ResourceVersion)
		Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "a third watch: %v", err)
		w, err := instances(c, "a", ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
		Expect(err).NotTo(HaveOccurred(), "another resource")
		open = append(open, w)
		w, err = resumeNAs(ctx, c, "b", ns, list.ResourceVersion)
		Expect(err).NotTo(HaveOccurred(), "another host")
		open = append(open, w)

		open[0].Stop()
		Eventually(func() error {
			w, err := resumeNAs(ctx, c, "a", ns, list.ResourceVersion)
			if err == nil {
				open = append(open, w)
			}
			return err
		}).Should(Succeed(), "a slot is free again once a watch ended")
	})

	It("counts a watch from resourceVersion 0 as a relist: it takes one of the host's relist slots", func(ctx SpecContext) {
		ns := "rv0-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web.e1", "a"), "a", "eth0")
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "other.e1", "b"), "b", "eth0")
		start := time.Now()
		w, err := nas(c, "a", ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: "0"})
		Expect(err).NotTo(HaveOccurred())
		defer w.Stop()
		err = listOnce(ctx, c, "a", ns)
		Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "a's second relist while its watch from 0 holds its share (after %v): %v", time.Since(start), err)
		Expect(listOnce(ctx, c, "b", ns)).To(Succeed(), "b's share is its own")
		ev, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())
		Expect(ev.Type).To(Equal(watch.Added), "its initial events go through the boundary")
		Expect(ev.Object.(*runtimev1alpha1.NetworkAttachment).Name).To(Equal("web.e1.eth0"))
		GinkgoWriter.Printf("the watch from 0's first event after %v\n", time.Since(start))
		Eventually(func() error { return listOnce(ctx, c, "a", ns) }, 15*time.Second, 200*time.Millisecond).Should(Succeed(), "the watch from 0 gives its slot back (legacyRelistHold)")
	})
})

var _ = Describe("a cell whose revocation watch is interrupted without a compaction", Ordered, func() {
	var (
		c   *testenv.Cell
		adm client.Client
	)
	BeforeAll(func() {
		c = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_INTERRUPT_REVOCATIONS_AFTER=8s", "ECTOBASE_CELL_INTERRUPT_FOR=2s"))
		adm = cellAdmin(c)
	})

	It("watches on from its progress: no host's resume is refused, no open watch ended for it", func(ctx SpecContext) {
		ns := "blip-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web.e1", "a"), "a", "eth0")
		before, err := nas(c, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		w := watchList(ctx, c, "a", ns)
		defer w.Stop()
		_, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue())
		revocationsBefore := replicaMetric(c, "ectobase_cell_boundary_watch_ends_total", `reason="revocation"`)

		By("the interruption (8 s after the start, for 2 s), while etcd moves on")
		time.Sleep(12 * time.Second)
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web.e2", "a"), "a", "eth0")
		Eventually(readyz, 30*time.Second, 200*time.Millisecond).WithArguments(c).Should(Equal(http.StatusOK))

		Eventually(func() error {
			w, err := resumeNAs(ctx, c, "a", ns, before.ResourceVersion)
			if err == nil {
				w.Stop()
			}
			return err
		}, 10*time.Second, 200*time.Millisecond).Should(Succeed(), "a resume from before the interruption is no 410")
		ev, ok := nextEvent(w, 10*time.Second)
		Expect(ok).To(BeTrue(), "the open watch goes on")
		Expect(ev.Object.(*runtimev1alpha1.NetworkAttachment).Name).To(Equal("web.e2.eth0"))
		Expect(replicaMetric(c, "ectobase_cell_boundary_watch_ends_total", `reason="revocation"`)).To(Equal(revocationsBefore),
			"no watch ended as a revocation")
	})
})

var _ = Describe("a late replica's watch-lists", Ordered, func() {
	var (
		normal, late *testenv.Cell
		adm          client.Client
	)
	BeforeAll(func() {
		normal = testenv.StartCell()
		late = normal.StartReplica(testenv.WithFaults("ECTOBASE_CELL_REVOCATION_DELAY=3s"))
		adm = cellAdmin(normal)
	})

	It("deliver their initial events and initial-events-end bookmark only once the replica has applied every revocation before them", func(ctx SpecContext) {
		ns := "wl-" + uuidShort()
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web.e1", "a"), "a", "eth0")
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web.e2", "a"), "a", "eth0")
		rebound := bindInstanceIn(ctx, adm, ns, "web.e1", "b") // its grant still carries a's label

		start := time.Now()
		w, err := nas(late, "a", ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", SendInitialEvents: ptr.To(true),
			AllowWatchBookmarks: true, ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan})
		Expect(err).NotTo(HaveOccurred())
		defer w.Stop()
		var added []string
		var endAt time.Duration
		var end metav1.Object
		deadline := time.After(20 * time.Second)
	loop:
		for {
			select {
			case ev, ok := <-w.ResultChan():
				Expect(ok).To(BeTrue(), "the watch-list ended before its initial events did")
				o := ev.Object.(*runtimev1alpha1.NetworkAttachment)
				if ev.Type == watch.Bookmark {
					if o.Annotations[metav1.InitialEventsAnnotationKey] == "true" {
						endAt, end = time.Since(start), o
						break loop
					}
					continue
				}
				Expect(ev.Type).To(Equal(watch.Added))
				added = append(added, o.Name)
				Expect(rvOf(o)).To(BeNumerically("<", rvOf(rebound)), "an initial event at %s, past the rebind at %s", o.ResourceVersion, rebound.ResourceVersion)
			case <-deadline:
				Fail("no initial-events-end bookmark")
			}
		}
		GinkgoWriter.Printf("initial events %v, end bookmark at %s after %v (rebind at %s)\n", added, end.GetResourceVersion(), endAt, rebound.ResourceVersion)
		Expect(added).To(ConsistOf("web.e2.eth0"), "the rebound instance's grant is not a's")
		Expect(rvOf(end.(client.Object))).To(BeNumerically(">=", rvOf(rebound)))
		Expect(endAt).To(BeNumerically(">=", 2*time.Second), "the end bookmark waited for the late replica to apply the rebind")
		evs, closed := changes(w, time.Second)
		Expect(closed).To(BeFalse(), "a watch-list started after the revocation is not ended by it")
		Expect(evs).To(BeEmpty())
	})
})

// balancer is a TCP load balancer in front of a cell's replicas, as a
// Service is: each new connection goes to the first replica whose /readyz
// answers 200 (an endpoint drops out of a Service while it is unready).
type balancer struct {
	l        net.Listener
	replicas []*testenv.Cell
	conns    []atomic.Int64
	wg       sync.WaitGroup
}

func newBalancer(replicas ...*testenv.Cell) *balancer {
	GinkgoHelper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	b := &balancer{l: l, replicas: replicas, conns: make([]atomic.Int64, len(replicas))}
	b.wg.Add(1)
	go b.serve()
	DeferCleanup(func() { _ = l.Close(); b.wg.Wait() })
	return b
}

func (b *balancer) URL() string { return "https://" + b.l.Addr().String() }

func (b *balancer) serve() {
	defer b.wg.Done()
	for {
		in, err := b.l.Accept()
		if err != nil {
			return
		}
		i := 0
		for j, r := range b.replicas {
			if readyz(r) == http.StatusOK {
				i = j
				break
			}
		}
		b.conns[i].Add(1)
		u, _ := url.Parse(b.replicas[i].Host)
		go func() {
			out, err := net.Dial("tcp", u.Host)
			if err != nil {
				_ = in.Close()
				return
			}
			go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
			_, _ = io.Copy(in, out)
			_ = in.Close()
		}()
	}
}

var _ = Describe("a cell with a replica that becomes unhealthy", Ordered, func() {
	var (
		sick, healthy *testenv.Cell
		adm           client.Client
	)
	BeforeAll(func() {
		sick = testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_STALL_REVOCATIONS_AFTER=20s", "ECTOBASE_CELL_LAG_BOUND=2s"))
		healthy = sick.StartReplica()
		adm = cellAdmin(healthy)
	})

	It("sends its hosts' clients, through the Service, to a healthy replica", func(ctx SpecContext) {
		lb := newBalancer(sick, healthy)
		ns := "sick-" + uuidShort()
		bindInstanceIn(ctx, adm, ns, "web.e1", "a")
		cfg := sick.HostConfig("a")
		cfg.Host = lb.URL()
		cfg.QPS = -1
		f := externalversions.NewSharedInformerFactoryWithOptions(versioned.NewForConfigOrDie(cfg), 0, externalversions.WithNamespace(ns),
			externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "a" }))
		inf := f.Runtime().V1alpha1().MachineInstances().Informer()
		ictx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.Start(ictx.Done())
		Eventually(inf.GetStore().ListKeys).Should(ConsistOf(ns + "/web.e1"))
		Expect(lb.conns[0].Load()).To(BeNumerically(">=", 1), "the host's client starts on the replica that will fail")
		Expect(lb.conns[1].Load()).To(BeZero())

		By("the replica's revocation watch stalling: unready, then degraded")
		Eventually(func() int {
			bindInstanceIn(ctx, adm, "sick-other-"+uuidShort(), "x.e1", "c") // etcd moves on
			return readyz(sick)
		}, time.Minute, time.Second).ShouldNot(Equal(http.StatusOK))

		By("the host's informer reconnecting to the healthy replica")
		Eventually(func() float64 { return replicaMetric(healthy, "ectobase_cell_boundary_open_watches") }, time.Minute, 500*time.Millisecond).
			Should(BeNumerically(">=", 1), "the host's watch is served by the healthy replica")
		Expect(lb.conns[1].Load()).To(BeNumerically(">=", 1))
		Eventually(func() float64 { return replicaMetric(sick, "ectobase_cell_boundary_open_watches") }, 30*time.Second).Should(BeZero())
		bindInstanceIn(ctx, adm, ns, "web.e2", "a")
		Eventually(inf.GetStore().ListKeys, 30*time.Second).Should(ConsistOf(ns+"/web.e1", ns+"/web.e2"))
		GinkgoWriter.Printf("connections: sick %d, healthy %d\n", lb.conns[0].Load(), lb.conns[1].Load())

		By("the degraded replica refusing a host's list retryably, with nothing internal in the answer")
		_, err := instances(sick, "a", ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(apierrors.IsServiceUnavailable(err)).To(BeTrue(), "%v", err)
		Expect(retryable(err)).To(BeTrue())
		for _, s := range []string{"etcd", "revision", "stall", "behind"} {
			Expect(strings.ToLower(err.Error())).NotTo(ContainSubstring(s))
		}
		code, body := anonymousGet(sick, "/readyz?verbose")
		Expect(code).NotTo(Equal(http.StatusOK))
		Expect(body).To(ContainSubstring("[-]cell-revocations failed: reason withheld"))
		for _, s := range []string{"revision", "behind", "answered", "stall"} {
			Expect(strings.ToLower(body)).NotTo(ContainSubstring(s), "/readyz?verbose: %s", body)
		}
	})
})

// anonymousGet GETs path from c without a client certificate.
func anonymousGet(c *testenv.Cell, path string) (int, string) {
	GinkgoHelper()
	code, body, err := testenv.HTTPDo(c.AnonymousConfig(), http.MethodGet, path)
	Expect(err).NotTo(HaveOccurred())
	return code, body
}

var _ = Describe("deletions in a cell, which runs no garbage collector", func() {
	It("never hang on a foreground or orphan propagation policy", func(ctx SpecContext) {
		ns := "gc-" + uuidShort()
		for _, policy := range []metav1.DeletionPropagation{metav1.DeletePropagationForeground, metav1.DeletePropagationOrphan} {
			name := fmt.Sprintf("web-%s.e1", strings.ToLower(string(policy)))
			inst := bindInstance(ctx, ns, name, "a")
			grantFor(ctx, inst, "a", "eth0")
			Expect(admin.Delete(ctx, inst, client.PropagationPolicy(policy))).To(Succeed())
			Eventually(func() bool {
				return apierrors.IsNotFound(admin.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}))
			}).Should(BeTrue(), "%s deletion of an instance with a grant copy", policy)
		}
	})
})
