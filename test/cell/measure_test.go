// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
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

// metric sums the samples of name (with all of labels, if any) in a
// Prometheus text exposition.
func metric(text, name string, labels ...string) float64 {
	var sum float64
	for _, l := range strings.Split(text, "\n") {
		if strings.HasPrefix(l, "#") {
			continue
		}
		head, value, ok := strings.Cut(l, " ")
		if !ok {
			continue
		}
		base, _, _ := strings.Cut(head, "{")
		if base != name || !allIn(head, labels) {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err == nil {
			sum += v
		}
	}
	return sum
}

func allIn(s string, parts []string) bool {
	for _, p := range parts {
		if !strings.Contains(s, p) {
			return false
		}
	}
	return true
}

// quantile estimates the q-quantile of histogram name from its buckets.
func quantile(text, name string, q float64) float64 {
	type bucket struct{ le, n float64 }
	var bs []bucket
	for _, l := range strings.Split(text, "\n") {
		if !strings.HasPrefix(l, name+"_bucket{") {
			continue
		}
		le := l[strings.Index(l, `le="`)+4:]
		le = le[:strings.Index(le, `"`)]
		_, value, _ := strings.Cut(l, " ")
		n, _ := strconv.ParseFloat(strings.TrimSpace(value), 64)
		lv, err := strconv.ParseFloat(le, 64)
		if err != nil || le == "+Inf" {
			continue
		}
		bs = append(bs, bucket{lv, n})
	}
	slices.SortFunc(bs, func(a, b bucket) int { return int((a.le - b.le) * 1e9) })
	total := metric(text, name+"_count")
	for _, b := range bs {
		if total > 0 && b.n/total >= q {
			return b.le
		}
	}
	return -1
}

// The measurement of the HA watch design at a moderate scale (cell-apiserver
// spec §10a.2): 50 hosts × 4 watches over 2 replicas, a quiet instance
// collection while grant copies and Leases are updated heavily (the case
// where the fence needs progress notifications), then every host
// reconnecting at once. Run it with ECTOBASE_CELL_MEASURE=1; it writes its
// report to GinkgoWriter and to $ECTOBASE_CELL_MEASURE_OUT.
var _ = Describe("the HA watch measurement", Ordered, func() {
	const hosts, load = 50, 30 * time.Second
	var (
		replicas []*testenv.Cell
		adm      client.Client
	)
	BeforeAll(func() {
		if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
			Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
		}
		first := testenv.StartCell()
		replicas = []*testenv.Cell{first, first.StartReplica()}
		adm = cellAdmin(first)
	})

	It("reports progress requests, waits, releases, latency, memory and etcd requests under load and a reconnect storm", func(ctx SpecContext) {
		ns := "measure-" + uuidShort()
		grants := make([]*runtimev1alpha1.NetworkAttachment, hosts)
		for i := range hosts {
			h := fmt.Sprintf("h%d", i)
			grants[i] = grantForIn(ctx, adm, bindInstanceIn(ctx, adm, ns, "web"+strconv.Itoa(i)+".e1", h), h, "eth0")
			Expect(adm.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-system", Name: h},
				Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(h)}})).To(Succeed())
		}

		type hostWatches struct {
			host string
			cfg  *rest.Config
			last []string // the last resourceVersion per watch
			ws   []watch.Interface
		}
		var (
			mu       sync.Mutex
			lags     []time.Duration
			events   atomic.Int64
			hostList []*hostWatches
		)
		consume := func(w watch.Interface, hw *hostWatches, i int) {
			for ev := range w.ResultChan() {
				events.Add(1)
				o, ok := ev.Object.(client.Object)
				if !ok {
					continue
				}
				mu.Lock()
				hw.last[i] = o.GetResourceVersion()
				if ts := o.GetAnnotations()["ts"]; ts != "" && ev.Type == watch.Modified {
					n, _ := strconv.ParseInt(ts, 10, 64)
					lags = append(lags, time.Since(time.Unix(0, n)))
				}
				mu.Unlock()
			}
		}
		open := func(hw *hostWatches, resume bool) error {
			cs := versioned.NewForConfigOrDie(hw.cfg).RuntimeV1alpha1()
			sel := metav1.ListOptions{LabelSelector: hostSel + hw.host, AllowWatchBookmarks: true}
			list := func(rv string) metav1.ListOptions {
				o := sel
				if resume && rv != "" {
					o.ResourceVersion = rv
				} else {
					o.SendInitialEvents, o.ResourceVersionMatch = ptr.To(true), metav1.ResourceVersionMatchNotOlderThan
				}
				return o
			}
			hostOpts := list(hw.last[3])
			hostOpts.LabelSelector, hostOpts.FieldSelector = "", "metadata.name="+hw.host
			watches := []func() (watch.Interface, error){
				func() (watch.Interface, error) { return cs.MachineInstances(ns).Watch(ctx, list(hw.last[0])) },
				func() (watch.Interface, error) { return cs.NetworkAttachments(ns).Watch(ctx, list(hw.last[1])) },
				func() (watch.Interface, error) { return cs.VolumeAttachments(ns).Watch(ctx, list(hw.last[2])) },
				func() (watch.Interface, error) { return cs.Hosts().Watch(ctx, hostOpts) },
			}
			hw.ws = make([]watch.Interface, len(watches))
			for i, f := range watches {
				w, err := f()
				if err != nil {
					return err
				}
				hw.ws[i] = w
				go consume(w, hw, i)
			}
			return nil
		}
		for i := range hosts {
			h := fmt.Sprintf("h%d", i)
			cfg := replicas[i%2].HostConfig(h)
			cfg.QPS = -1
			hw := &hostWatches{host: h, cfg: cfg, last: make([]string, 4)}
			Expect(open(hw, false)).To(Succeed())
			hostList = append(hostList, hw)
		}
		time.Sleep(3 * time.Second)
		before := []string{replicas[0].Metrics(), replicas[1].Metrics()}

		By("loading grant copies and Leases while the instances stay quiet")
		lctx, stop := context.WithTimeout(ctx, load)
		defer stop()
		var grantWrites, leaseWrites atomic.Int64
		var wg sync.WaitGroup
		for worker := range 4 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				for i := worker; lctx.Err() == nil; i = (i + 4) % hosts {
					g := grants[i].DeepCopy()
					patch := fmt.Sprintf(`{"metadata":{"annotations":{"ts":%q}}}`, strconv.FormatInt(time.Now().UnixNano(), 10))
					if adm.Patch(lctx, g, client.RawPatch("application/merge-patch+json", []byte(patch))) == nil {
						grantWrites.Add(1)
					}
				}
			}()
			go func() {
				defer wg.Done()
				for i := worker; lctx.Err() == nil; i = (i + 4) % hosts {
					l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-system", Name: fmt.Sprintf("h%d", i)}}
					patch := fmt.Sprintf(`{"spec":{"renewTime":%q}}`, metav1.NowMicro().Format(metav1.RFC3339Micro))
					if adm.Patch(lctx, l, client.RawPatch("application/merge-patch+json", []byte(patch))) == nil {
						leaseWrites.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		time.Sleep(2 * time.Second)
		after := []string{replicas[0].Metrics(), replicas[1].Metrics()}

		By("every host reconnecting at once")
		for _, hw := range hostList {
			for _, w := range hw.ws {
				w.Stop()
			}
		}
		time.Sleep(time.Second)
		stormStart := time.Now()
		var refused, failed atomic.Int64
		var swg sync.WaitGroup
		for _, hw := range hostList {
			swg.Add(1)
			go func() {
				defer swg.Done()
				for {
					err := open(hw, true)
					switch {
					case err == nil:
						return
					case apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err):
						refused.Add(1)
						time.Sleep(time.Second)
					default:
						failed.Add(1)
						return
					}
				}
			}()
		}
		swg.Wait()
		storm := time.Since(stormStart)
		time.Sleep(2 * time.Second)
		stormed := []string{replicas[0].Metrics(), replicas[1].Metrics()}

		var b strings.Builder
		fmt.Fprintf(&b, "HA watch measurement: %d hosts x 4 watches over 2 replicas; %v of load\n", hosts, load)
		fmt.Fprintf(&b, "writes: %d grant copies (%.0f/s), %d Leases (%.0f/s); instances quiet; events delivered: %d\n",
			grantWrites.Load(), float64(grantWrites.Load())/load.Seconds(), leaseWrites.Load(), float64(leaseWrites.Load())/load.Seconds(), events.Load())
		mu.Lock()
		slices.Sort(lags)
		if n := len(lags); n > 0 {
			fmt.Fprintf(&b, "grant update -> host delivery: n=%d p50 %v p99 %v max %v\n", n, lags[n/2], lags[n*99/100], lags[n-1])
		}
		mu.Unlock()
		for r := range replicas {
			d := func(name string, labels ...string) float64 {
				return metric(after[r], name, labels...) - metric(before[r], name, labels...)
			}
			const p = "ectobase_cell_boundary_"
			fmt.Fprintf(&b, "replica %d under load: progress requests %.0f (%.1f/s), advances %.0f, released per advance mean %.2f, "+
				"progress wait mean %.2f ms (p99 <= %.4f s), waiters now %.0f, open watches %.0f, goroutines %.0f, RSS %.1f MiB, "+
				"etcd requests %.0f (%.1f/s)\n",
				r, d(p+"progress_requests_total"), d(p+"progress_requests_total")/load.Seconds(), d(p+"progress_advances_total"),
				d(p+"released_per_advance_sum")/max(1, d(p+"released_per_advance_count")),
				1000*d(p+"progress_wait_seconds_sum")/max(1, d(p+"progress_wait_seconds_count")), quantile(after[r], p+"progress_wait_seconds", 0.99),
				metric(after[r], p+"progress_waiters"), metric(after[r], p+"open_watches"), metric(after[r], "go_goroutines"),
				metric(after[r], "process_resident_memory_bytes")/(1<<20),
				d("etcd_request_duration_seconds_count"), d("etcd_request_duration_seconds_count")/load.Seconds())
			s := func(name string, labels ...string) float64 {
				return metric(stormed[r], name, labels...) - metric(after[r], name, labels...)
			}
			fmt.Fprintf(&b, "replica %d reconnect storm: ends ordinary %.0f, revocation %.0f, progress timeouts %.0f; refusals revoked %.0f, "+
				"floor %.0f, lagging %.0f, queue %.0f; etcd requests %.0f; goroutines %.0f, RSS %.1f MiB, open watches %.0f\n",
				r, s(p+"watch_ends_total", `reason="ordinary"`), s(p+"watch_ends_total", `reason="revocation"`), s(p+"watch_ends_total", `reason="progress_timeout"`),
				s(p+"watch_refusals_total", `reason="revoked"`), s(p+"watch_refusals_total", `reason="floor"`),
				s(p+"watch_refusals_total", `reason="lagging"`), s(p+"watch_refusals_total", `reason="queue"`),
				s("etcd_request_duration_seconds_count"), metric(stormed[r], "go_goroutines"),
				metric(stormed[r], "process_resident_memory_bytes")/(1<<20), metric(stormed[r], p+"open_watches"))
		}
		fmt.Fprintf(&b, "reconnect storm: %d hosts x 4 watches reopened in %v; client retries after 429/503: %d; failures: %d\n",
			hosts, storm.Round(time.Millisecond), refused.Load(), failed.Load())
		GinkgoWriter.Print(b.String())
		if out := os.Getenv("ECTOBASE_CELL_MEASURE_OUT"); out != "" {
			Expect(os.WriteFile(out, []byte(b.String()), 0o600)).To(Succeed())
		}
		Expect(failed.Load()).To(BeZero())
		for _, hw := range hostList {
			for _, w := range hw.ws {
				w.Stop()
			}
		}
	})
})
