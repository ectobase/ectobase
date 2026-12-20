// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The fenced boundary's measurement (B7.4b.15 Step 7, design §4.20): what
// the barrier costs a hypervisor's GET, LIST and watch, against an admin's
// direct quorum read as the baseline; the barrier's etcd reads per request
// as concurrency rises (coalescing); watch delivery; a stalled follower; and
// recovery after a compaction past the follower and after a replica
// restart. Run it with ECTOBASE_CELL_MEASURE=1; it writes its report to
// GinkgoWriter and appends it to $ECTOBASE_CELL_MEASURE_OUT.
var _ = Describe("the fenced boundary's measurement", Ordered, func() {
	// host is the hypervisor of the single-host specs; clients each
	// client of the concurrency spec its own host, fm0 to fm127, bound one
	// instance and its grant each.
	const host, clients = "fm", 128
	var (
		c   *testenv.Cell
		adm client.Client
		ns  string
		rep strings.Builder
	)
	hvAs := func(cl *testenv.Cell, h string) *versioned.Clientset {
		cfg := cl.HostConfig(h)
		cfg.QPS = -1
		return versioned.NewForConfigOrDie(cfg)
	}
	hv := func(cl *testenv.Cell) *versioned.Clientset {
		cfg := cl.HostConfig(host)
		cfg.QPS = -1
		return versioned.NewForConfigOrDie(cfg)
	}
	report := func(format string, args ...any) {
		fmt.Fprintf(&rep, format+"\n", args...)
	}
	BeforeAll(func(ctx SpecContext) {
		if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
			Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
		}
		c = testenv.StartCell()
		adm = cellAdmin(c)
		ns = "fmeasure-" + uuidShort()
		for i := range clients {
			h := fmt.Sprintf("fm%d", i)
			grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, fmt.Sprintf("web%d.e1", i), h), h, "eth0")
		}
		grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "solo.e1", host), host, "eth0")
	})
	AfterAll(func() {
		if rep.Len() == 0 {
			return
		}
		_, _ = fmt.Fprint(GinkgoWriter, rep.String())
		if out := os.Getenv("ECTOBASE_CELL_MEASURE_OUT"); out != "" {
			f, err := os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = f.Close() }()
			_, err = f.WriteString(rep.String())
			Expect(err).NotTo(HaveOccurred())
		}
	})

	// run makes n requests over conc goroutines, goroutine g calling op(g,
	// i), and returns the sorted latencies of those answered and how many
	// were refused (any error: a 429 or 503 the client gave up retrying).
	run := func(conc, n int, op func(g, i int) error) ([]time.Duration, int) {
		var mu sync.Mutex
		var lat []time.Duration
		var next, refused atomic.Int64
		var wg sync.WaitGroup
		for g := range conc {
			wg.Go(func() {
				for {
					i := int(next.Add(1)) - 1
					if i >= n {
						return
					}
					start := time.Now()
					if err := op(g, i); err != nil {
						refused.Add(1)
						continue
					}
					d := time.Since(start)
					mu.Lock()
					lat = append(lat, d)
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		slices.Sort(lat)
		return lat, int(refused.Load())
	}
	pct := func(lat []time.Duration, p int) time.Duration {
		if len(lat) == 0 {
			return 0
		}
		return lat[min(len(lat)-1, len(lat)*p/100)]
	}
	const prefix = "ectobase_cell_boundary_"

	It("reports GET and LIST latency and the barrier's etcd reads per request at 1, 16 and 128 concurrent clients", func(ctx SpecContext) {
		hs := make([]*versioned.Clientset, clients)
		for g := range clients {
			hs[g] = hvAs(c, fmt.Sprintf("fm%d", g))
		}
		for _, conc := range []int{1, 16, 128} {
			n := max(200, conc*4)
			for _, kind := range []string{"GET", "LIST"} {
				// Client g is host fm<g>: it reads its own instance, lists
				// its own grants.
				op := func(g, _ int) error {
					if kind == "GET" {
						_, err := hs[g].RuntimeV1alpha1().MachineInstances(ns).Get(ctx, fmt.Sprintf("web%d.e1", g), metav1.GetOptions{})
						return err
					}
					_, err := hs[g].RuntimeV1alpha1().NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + fmt.Sprintf("fm%d", g)})
					return err
				}
				before := c.Metrics()
				lat, refused := run(conc, n, op)
				after := c.Metrics()
				calls := metric(after, prefix+"barrier_calls_total") - metric(before, prefix+"barrier_calls_total")
				reads := metric(after, prefix+"barrier_reads_total") - metric(before, prefix+"barrier_reads_total")
				base, _ := run(conc, n, func(g, _ int) error {
					if kind == "GET" {
						return adm.Get(ctx, client.ObjectKey{Namespace: ns, Name: fmt.Sprintf("web%d.e1", g)}, &runtimev1alpha1.MachineInstance{})
					}
					return adm.List(ctx, &runtimev1alpha1.NetworkAttachmentList{}, client.InNamespace(ns),
						client.MatchingLabels{runtimev1alpha1.LabelHost: fmt.Sprintf("fm%d", g)})
				})
				report("hypervisor %s x%d at %d concurrent hosts: p50 %v p99 %v, %d refused; direct quorum read p50 %v p99 %v; barrier reads %.0f for %.0f calls (%.3f per request)",
					kind, n, conc, pct(lat, 50), pct(lat, 99), refused, pct(base, 50), pct(base, 99), reads, calls, reads/max(1, calls))
			}
		}

		By("one host listing with 16 concurrent requests (its relists are bounded)")
		h := hv(c)
		lat, refused := run(16, 200, func(_, _ int) error {
			_, err := h.RuntimeV1alpha1().NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + host})
			return err
		})
		report("one host LIST x200 at 16 concurrent: p50 %v p99 %v, %d refused (the per-host relist bound)", pct(lat, 50), pct(lat, 99), refused)
	})

	It("reports watch delivery latency", func(ctx SpecContext) {
		w, err := hv(c).RuntimeV1alpha1().MachineInstances(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + host, ResourceVersion: "0"})
		Expect(err).NotTo(HaveOccurred())
		defer w.Stop()
		seen := map[string]chan time.Time{}
		var mu sync.Mutex
		go func() {
			for ev := range w.ResultChan() {
				o, ok := ev.Object.(metav1.Object)
				if !ok {
					continue
				}
				mu.Lock()
				ch := seen[o.GetAnnotations()["measure"]]
				mu.Unlock()
				if ch != nil {
					select {
					case ch <- time.Now():
					default:
					}
				}
			}
		}()
		var lat []time.Duration
		for i := range 100 {
			tag := fmt.Sprintf("m%d", i)
			ch := make(chan time.Time, 1)
			mu.Lock()
			seen[tag] = ch
			mu.Unlock()
			patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{"measure":%q}}}`, tag))
			start := time.Now()
			Expect(adm.Patch(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "solo.e1"}},
				client.RawPatch(types.MergePatchType, patch))).To(Succeed())
			select {
			case at := <-ch:
				lat = append(lat, at.Sub(start))
			case <-time.After(10 * time.Second):
				Fail("an update was not delivered within 10 s")
			}
		}
		slices.Sort(lat)
		report("watch delivery (admin update -> hypervisor event), n=%d: p50 %v p99 %v max %v", len(lat), pct(lat, 50), pct(lat, 99), lat[len(lat)-1])
	})

	// probe GETs as the hypervisor every 50 ms for d and returns how many
	// answered 503, and how long the first failure to the next success took.
	probe := func(ctx context.Context, h *versioned.Clientset, d time.Duration) (total, unavailable int, outage, slowest time.Duration) {
		var firstFail time.Time
		end := time.Now().Add(d)
		for time.Now().Before(end) {
			at := time.Now()
			_, err := h.RuntimeV1alpha1().MachineInstances(ns).Get(ctx, "solo.e1", metav1.GetOptions{})
			slowest = max(slowest, time.Since(at))
			total++
			switch {
			case err != nil:
				if apierrors.IsServiceUnavailable(err) || apierrors.IsTooManyRequests(err) || apierrors.IsTimeout(err) {
					unavailable++
				}
				if firstFail.IsZero() {
					firstFail = time.Now()
				}
			case !firstFail.IsZero() && outage == 0:
				outage = time.Since(firstFail)
			}
			time.Sleep(50 * time.Millisecond)
		}
		return total, unavailable, outage, slowest
	}

	It("reports a stalled follower's 503 rate and its recovery time", func(ctx SpecContext) {
		sick := testenv.StartCell(testenv.WithFaults("ECTOBASE_CELL_INTERRUPT_REVOCATIONS_AFTER=6s", "ECTOBASE_CELL_INTERRUPT_FOR=4s"))
		sadm := cellAdmin(sick)
		sns := ns
		bindInstanceIn(ctx, sadm, sns, "solo.e1", host)
		churn := bindInstanceIn(ctx, sadm, sns, "churn.e1", "fm-other")
		// Writes move etcd's revision past the stalled follower's
		// progress: a barrier then waits for it.
		wctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; wctx.Err() == nil; i++ {
				_ = sadm.Patch(wctx, churn.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(fmt.Sprintf(`{"metadata":{"annotations":{"churn":"%d"}}}`, i))))
				time.Sleep(100 * time.Millisecond)
			}
		}()
		total, unavailable, outage, slowest := probe(ctx, hv(sick), 16*time.Second)
		stop()
		<-done
		report("stalled follower (revocations interrupted 4 s, 6 s after start): %d of %d GETs refused (503/429/504), %.1f%%; outage to recovery %v; slowest GET %v",
			unavailable, total, 100*float64(unavailable)/float64(max(1, total)), outage, slowest)
	})

	It("reports recovery after a compaction past the follower and after a replica restart", func(ctx SpecContext) {
		h := hv(c)
		etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{c.EtcdURL}, DialTimeout: 5 * time.Second})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = etcd.Close() }()
		for i := range 50 {
			Expect(adm.Patch(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "solo.e1"}},
				client.RawPatch(types.MergePatchType, []byte(fmt.Sprintf(`{"metadata":{"annotations":{"churn":"%d"}}}`, i))))).To(Succeed())
		}
		status, err := etcd.Status(ctx, c.EtcdURL)
		Expect(err).NotTo(HaveOccurred())
		start := time.Now()
		_, err = etcd.Compact(ctx, status.Header.Revision)
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() error {
			_, err := h.RuntimeV1alpha1().MachineInstances(ns).Get(ctx, "solo.e1", metav1.GetOptions{})
			return err
		}).WithTimeout(time.Minute).WithPolling(20 * time.Millisecond).Should(Succeed())
		get := time.Since(start)
		Eventually(func() error {
			w, err := h.RuntimeV1alpha1().MachineInstances(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + host})
			if err == nil {
				w.Stop()
			}
			return err
		}).WithTimeout(time.Minute).WithPolling(20 * time.Millisecond).Should(Succeed())
		report("compaction at the current revision: hypervisor GET served again after %v, a watch established after %v", get, time.Since(start))

		start = time.Now()
		c.Restart()
		restarted := time.Since(start)
		Eventually(func() error {
			_, err := h.RuntimeV1alpha1().MachineInstances(ns).Get(ctx, "solo.e1", metav1.GetOptions{})
			return err
		}).WithTimeout(time.Minute).WithPolling(20 * time.Millisecond).Should(Succeed())
		report("replica restart: ready after %v, hypervisor GET served again %v after the restart began", restarted, time.Since(start))
	})
})
