// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The allocation measurements (cell allocation and fencing design §4.11,
// plan B B7.4b.13 Step 5): the three proposed limits (reserve+bind+confirm
// p99 at 256 entries, the record's size at 512 entries, the conflict-retry
// rate of a 50-instance burst), placements per second over 1, 8 and 64
// independent hosts, cell API writes and etcd requests per placement, the
// sweep at 100 hosts x 100 instances, and the record write latency at 16,
// 128, 256 and 512 entries. They run against the suite's cell and its cell
// scheduler, as cmd/ectobase-cell-scheduler assembles it. Run them with
// ECTOBASE_CELL_MEASURE=1; the report goes to GinkgoWriter and is appended
// to $ECTOBASE_CELL_MEASURE_OUT.
var _ = Describe("the allocation measurement", Ordered, func() {
	ctx := context.Background()
	var (
		ns    string
		hosts []string // every host of the measurement, so a phase can retire the last one's
		seq   atomic.Int64
		// mc is a cell admin's client without client-side throttling: the
		// measurement's own writes must not pace what it measures.
		mc client.Client
	)
	// report writes a line of the report at once, to GinkgoWriter and
	// appended to $ECTOBASE_CELL_MEASURE_OUT, so a later phase that fails
	// loses no earlier number.
	report := func(format string, args ...any) {
		line := fmt.Sprintf(format+"\n", args...)
		_, _ = fmt.Fprint(GinkgoWriter, line)
		if out := os.Getenv("ECTOBASE_CELL_MEASURE_OUT"); out != "" {
			f, err := os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			Expect(err).NotTo(HaveOccurred())
			_, err = f.WriteString(line)
			Expect(err).NotTo(HaveOccurred())
			Expect(f.Close()).To(Succeed())
		}
	}

	BeforeAll(func() {
		if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
			Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
		}
		ns = "measure-" + strconv.FormatInt(time.Now().UnixNano()%1e6, 10)
		cfg := cellEnv.AdminConfig()
		cfg.QPS = -1
		var err error
		mc, err = client.New(cfg, client.Options{Scheme: testenv.Scheme()})
		Expect(err).NotTo(HaveOccurred())
	})

	resources := func(cpu, mem string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}
	}
	renew := func(host string) {
		for range 2 { // the scheduler takes a host only once it saw a renewal happen
			lease := coordinationv1ac.Lease(host, runtimev1alpha1.DefaultHostLeaseNamespace).
				WithSpec(coordinationv1ac.LeaseSpec().WithHolderIdentity(testenv.HostLeaseHolder(ctx, mc, host)).
					WithLeaseDurationSeconds(600).WithRenewTime(metav1.NewMicroTime(time.Now())))
			Expect(mc.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		}
	}
	// newHosts creates n live, Ready hosts of the pool with cpu and mem
	// each, advertising evpn unlimited, and takes every earlier host of the
	// measurement out of service (not Ready), so a phase places only on its
	// own.
	newHosts := func(n int, cpu, mem string) []string {
		for _, h := range hosts {
			markReady(ctx, h, metav1.ConditionFalse)
		}
		var out []string
		for range n {
			name := fmt.Sprintf("%s-h%d", ns, seq.Add(1))
			h := &runtimev1alpha1.Host{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec:       runtimev1alpha1.HostSpec{Resources: resources(cpu, mem)},
			}
			Expect(mc.Create(ctx, h)).To(Succeed())
			Expect(mc.Status().Apply(ctx, runtimeac.Host(name).WithStatus(runtimeac.HostStatus().WithNetworkPlugins(
				runtimeac.NetworkPlugin().WithName("evpn").WithDeviceKinds(runtimev1alpha1.DeviceKindTAP).WithReady(true).WithUnlimited(true))),
				client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
			markReady(ctx, name, metav1.ConditionTrue)
			renew(name)
			Expect(testenv.ReadyHost(ctx, mc, name)).To(Succeed())
			out = append(out, name)
		}
		hosts = append(hosts, out...)
		return out
	}

	// scheduled records when the measurement first saw each instance of
	// ns HostScheduled=True, by its Machine's name, from a watch.
	var (
		schedMu   sync.Mutex
		scheduled = map[string]time.Time{}
		// The phases of a placement, as watched: the instance's entry first
		// seen on a record (reserve), its hostRef set (bind), its entry
		// Bound (confirm).
		reservedSeen, boundSeen, confirmedSeen = map[string]time.Time{}, map[string]time.Time{}, map[string]time.Time{}
		// readyAt is each placed instance's last write.
		readyAt = map[string]time.Time{}
	)
	firstSeen := func(m map[string]time.Time, name string, at time.Time) {
		schedMu.Lock()
		if _, ok := m[name]; !ok {
			m[name] = at
		}
		schedMu.Unlock()
	}
	BeforeAll(func() {
		cs := versioned.NewForConfigOrDie(cellEnv.AdminConfig())
		w, err := cs.RuntimeV1alpha1().MachineInstances(ns).Watch(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(w.Stop)
		go func() {
			for ev := range w.ResultChan() {
				inst, ok := ev.Object.(*runtimev1alpha1.MachineInstance)
				if !ok || ev.Type == watch.Deleted {
					continue
				}
				if inst.Spec.HostRef != nil {
					firstSeen(boundSeen, inst.Spec.MachineRef.Name, time.Now())
				}
				if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled); c != nil && c.Status == metav1.ConditionTrue {
					now := time.Now()
					schedMu.Lock()
					if _, seen := scheduled[inst.Spec.MachineRef.Name]; !seen {
						scheduled[inst.Spec.MachineRef.Name] = now
					}
					schedMu.Unlock()
				}
			}
		}()
	})
	BeforeAll(func() {
		cs := versioned.NewForConfigOrDie(cellEnv.AdminConfig())
		w, err := cs.RuntimeV1alpha1().HostAllocations().Watch(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(w.Stop)
		go func() {
			for ev := range w.ResultChan() {
				rec, ok := ev.Object.(*runtimev1alpha1.HostAllocation)
				if !ok || ev.Type == watch.Deleted {
					continue
				}
				now := time.Now()
				for _, e := range rec.Spec.Entries {
					if e.Instance.Namespace != ns {
						continue
					}
					machine := strings.TrimSuffix(e.Instance.Name, testenv.ExecutionName(""))
					firstSeen(reservedSeen, machine, now)
					if e.State == runtimev1alpha1.AllocationBound {
						firstSeen(confirmedSeen, machine, now)
					}
				}
			}
		}()
	})
	scheduledAt := func(name string) (time.Time, bool) {
		schedMu.Lock()
		defer schedMu.Unlock()
		t, ok := scheduled[name]
		return t, ok
	}

	// place creates the execution of the Machine name with one interface eth0 and its
	// Ready grant copy, with what they are made from (testenv.CreateExecution), and returns
	// when its last write (the grant's status) returned: from then on, only
	// the scheduler works on it.
	place := func(name, cpu, mem string) time.Time {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Labels: map[string]string{runtimev1alpha1.LabelCell: testCell}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Power:      runtimev1alpha1.PowerOn,
				Class:      runtimev1alpha1.InstanceClass{Name: "c-" + cpu, Resources: resources(cpu, mem)},
				CellRef:    &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: testenv.ExecutionName(name) + ".eth0"}},
			},
		}
		Expect(testenv.CreateExecution(ctx, mc, inst)).To(Succeed())
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: inst.Name + ".eth0", OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"}, Epoch: inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(testenv.CreateGrant(ctx, mc, na)).To(Succeed())
		na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")}
		Expect(mc.Status().Update(ctx, na)).To(Succeed())
		return time.Now()
	}
	// placeAll places names concurrently (workers at a time) and waits
	// until each is HostScheduled=True; it returns each one's latency from
	// its last write and the wall time from the first create to the last
	// HostScheduled.
	placeAll := func(names []string, cpu, mem string, workers int) ([]time.Duration, time.Duration) {
		start := time.Now()
		ready := make([]time.Time, len(names))
		var wg sync.WaitGroup
		next := atomic.Int64{}
		for range workers {
			wg.Go(func() {
				defer GinkgoRecover()
				for i := int(next.Add(1) - 1); i < len(names); i = int(next.Add(1) - 1) {
					ready[i] = place(names[i], cpu, mem)
				}
			})
		}
		wg.Wait()
		schedMu.Lock()
		for i, n := range names {
			readyAt[n] = ready[i]
		}
		schedMu.Unlock()
		var last time.Time
		lat := make([]time.Duration, len(names))
		Eventually(func(g Gomega) {
			for i, n := range names {
				t, ok := scheduledAt(n)
				g.Expect(ok).To(BeTrue(), "instance %s not scheduled yet", n)
				lat[i] = t.Sub(ready[i])
				if t.After(last) {
					last = t
				}
			}
		}).WithTimeout(10 * time.Minute).WithPolling(200 * time.Millisecond).Should(Succeed())
		return lat, last.Sub(start)
	}
	pct := func(d []time.Duration, q float64) time.Duration {
		s := slices.Clone(d)
		slices.Sort(s)
		return s[min(len(s)-1, int(float64(len(s))*q))]
	}
	// phases reports, for instances placed one at a time, each from its
	// last write (readyAt), the p50, p99 and max of each phase of
	// the placement as watched, and the slowest placement's phases.
	phases := func(names []string) {
		schedMu.Lock()
		defer schedMu.Unlock()
		from := readyAt
		steps := []struct {
			name     string
			from, to map[string]time.Time
		}{
			{"grant Ready -> entry Reserved seen", from, reservedSeen},
			{"Reserved -> hostRef seen (bind)", reservedSeen, boundSeen},
			{"bind -> entry Bound seen (confirm)", boundSeen, confirmedSeen},
			{"Bound -> HostScheduled=True seen", confirmedSeen, scheduled},
		}
		slowest, worst, at := "", time.Duration(0), 0
		for i, n := range names {
			if d := scheduled[n].Sub(from[n]); d > worst {
				slowest, worst, at = n, d, i
			}
		}
		report("  the slowest placement is number %d of %d", at+1, len(names))
		for _, s := range steps {
			var d []time.Duration
			for _, n := range names {
				d = append(d, s.to[n].Sub(s.from[n]))
			}
			report("  phase %s: p50 %v p99 %v max %v; in the slowest placement (%v): %v", s.name,
				pct(d, 0.5).Round(100*time.Microsecond), pct(d, 0.99).Round(100*time.Microsecond), pct(d, 1).Round(100*time.Microsecond),
				worst.Round(100*time.Microsecond), s.to[slowest].Sub(s.from[slowest]).Round(100*time.Microsecond))
		}
	}
	names := func(prefix string, n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("%s%d", prefix, seq.Add(1))
		}
		return out
	}
	// idle waits until the suite scheduler's two work queues are empty and
	// stay so for a second: the follow-up reconciles of an earlier phase
	// (each placement's own writes enqueue its instance once more) must
	// not be counted in the next phase's latency.
	idle := func() {
		depth := func() float64 {
			families, err := crmetrics.Registry.Gather()
			Expect(err).NotTo(HaveOccurred())
			total := 0.0
			for _, f := range families {
				if f.GetName() != "workqueue_depth" && f.GetName() != "workqueue_unfinished_work_seconds" {
					continue
				}
				for _, m := range f.GetMetric() {
					for _, l := range m.GetLabel() {
						if l.GetName() == "name" && (l.GetValue() == "host-scheduler" || l.GetValue() == "host-allocation") {
							total += m.GetGauge().GetValue()
						}
					}
				}
			}
			return total
		}
		Eventually(depth).WithTimeout(5 * time.Minute).Should(BeZero())
		Consistently(depth).WithTimeout(time.Second).Should(BeZero())
	}
	entries := func(host string) int {
		rec := &runtimev1alpha1.HostAllocation{}
		Expect(mc.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return len(rec.Spec.Entries)
	}

	It("fills one host to 512 entries: placement latency at 256 entries, record write latency and size", func() {
		h := newHosts(1, "1000", "10000Gi")[0]
		recordWrites := func(n int) {
			// A probe instance, which the scheduler is kept from, is reserved and
			// released on h's record (one update each, the whole record rewritten),
			// timed around the write alone.
			late.hold(true)
			defer late.hold(false)
			probe := &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns},
				Spec: runtimev1alpha1.MachineInstanceSpec{
					MachineRef: runtimev1alpha1.MachineReference{Name: fmt.Sprintf("probe%d", n), UID: types.UID(fmt.Sprintf("m-probe%d", n))},
					Class:      runtimev1alpha1.InstanceClass{Name: "c-10m", Resources: resources("10m", "16Mi")},
				},
			}
			Expect(testenv.CreateExecution(ctx, mc, probe)).To(Succeed())
			// timed writes the record as change makes it, retrying
			// (untimed) on a conflict with the scheduler's own record
			// writes; it records the latency of the write that succeeded,
			// none when change finds nothing to do.
			var lat []time.Duration
			timed := func(change func(rec *runtimev1alpha1.HostAllocation) bool) {
				for {
					rec := &runtimev1alpha1.HostAllocation{}
					Expect(mc.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
					if !change(rec) {
						return
					}
					t := time.Now()
					err := mc.Update(ctx, rec)
					if apierrors.IsConflict(err) {
						continue
					}
					Expect(err).NotTo(HaveOccurred())
					lat = append(lat, time.Since(t))
					return
				}
			}
			for range 20 {
				timed(func(rec *runtimev1alpha1.HostAllocation) bool {
					rec.Spec.Entries = append(rec.Spec.Entries, runtimev1alpha1.AllocationEntry{
						InstanceUID: probe.UID, Epoch: probe.Spec.Epoch, Instance: runtimev1alpha1.AllocationInstance{Namespace: ns, Name: probe.Name},
						MachineUID: probe.Spec.MachineRef.UID, Resources: probe.Spec.Class.Resources.DeepCopy(),
						State: runtimev1alpha1.AllocationReserved, ReservedAt: ptr.To(metav1.Now()), InstanceResourceVersion: probe.ResourceVersion,
					})
					return true
				})
				// Void the reservation (the instance moves past the reserved
				// revision), so its entry may be released; the scheduler's
				// settle may release it first.
				probe.Annotations = map[string]string{"void": strconv.FormatInt(time.Now().UnixNano(), 10)}
				Expect(mc.Update(ctx, probe)).To(Succeed())
				timed(func(rec *runtimev1alpha1.HostAllocation) bool {
					n := len(rec.Spec.Entries)
					rec.Spec.Entries = slices.DeleteFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return e.InstanceUID == probe.UID })
					return len(rec.Spec.Entries) < n
				})
			}
			Expect(mc.Delete(ctx, probe)).To(Succeed())
			report("record write latency at %d entries (%d writes, reserve/release of one entry): p50 %v p99 %v max %v",
				n, len(lat), pct(lat, 0.5).Round(10*time.Microsecond), pct(lat, 0.99).Round(10*time.Microsecond), pct(lat, 1).Round(10*time.Microsecond))
		}
		fillTo := func(n int) {
			if have := entries(h); have < n {
				placeAll(names("f", n-have), "10m", "16Mi", 8)
			}
			Expect(entries(h)).To(Equal(n))
		}
		fillTo(15)
		recordWrites(16)
		fillTo(127)
		recordWrites(128)
		fillTo(255)
		recordWrites(256)
		idle()

		By("placing 64 instances one at a time at 256 entries and above")
		var lat []time.Duration
		var one []string
		for range 64 {
			n := names("p", 1)
			l, _ := placeAll(n, "10m", "16Mi", 1)
			lat = append(lat, l...)
			one = append(one, n...)
		}
		report("placement latency (grant Ready -> HostScheduled=True observed: reserve+bind+confirm+label+status plus watch delivery), "+
			"one at a time at 255..318 entries, n=%d: p50 %v p95 %v p99 %v max %v [proposed: p99 < 100ms]",
			len(lat), pct(lat, 0.5).Round(100*time.Microsecond), pct(lat, 0.95).Round(100*time.Microsecond), pct(lat, 0.99).Round(100*time.Microsecond),
			pct(lat, 1).Round(100*time.Microsecond))
		phases(one)

		fillTo(511)
		recordWrites(512)
		fillTo(512)
		raw, err := versioned.NewForConfigOrDie(cellEnv.AdminConfig()).RuntimeV1alpha1().RESTClient().Get().
			Resource("hostallocations").Name(h).DoRaw(ctx)
		Expect(err).NotTo(HaveOccurred())
		report("record size at 512 entries, as served (JSON, managedFields included, one interface per entry): %d bytes (%.1f KiB) [proposed: <= 256 KiB]",
			len(raw), float64(len(raw))/1024)
	})

	It("bursts 50 instances onto 4 hosts: the conflict-retry rate", func() {
		newHosts(4, "1000", "10000Gi")
		idle()
		before := cellEnv.Metrics()
		_, wall := placeAll(names("b", 50), "10m", "16Mi", 50)
		after := cellEnv.Metrics()
		writes, conflicts := 0.0, 0.0
		for k, v := range requests(after, before) {
			if k.resource == "hostallocations" && writeVerb(k.verb) {
				writes += v
				if k.code == "409" {
					conflicts += v
				}
			}
		}
		report("50-instance burst onto 4 hosts: placed in %v; record writes %.0f, of which 409 Conflict %.0f (%.1f%%) [proposed: < 5%%]",
			wall.Round(time.Millisecond), writes, conflicts, 100*conflicts/max(1, writes))
	})

	It("places 64 instances over 1, 8 and 64 independent hosts: placements per second, writes and etcd requests per placement", func() {
		for _, n := range []int{1, 8, 64} {
			per := 64 / n
			newHosts(n, strconv.Itoa(per), strconv.Itoa(per)+"Gi")
			idle()
			before := cellEnv.Metrics()
			lat, wall := placeAll(names(fmt.Sprintf("n%d-", n), 64), "1", "1Gi", 8)
			after := cellEnv.Metrics()
			report("64 placements over %d hosts (%d per host, each host full after): %v, %.1f placements/s; latency p50 %v p99 %v",
				n, per, wall.Round(time.Millisecond), 64/wall.Seconds(), pct(lat, 0.5).Round(time.Millisecond), pct(lat, 0.99).Round(time.Millisecond))
			byKey := map[string]float64{}
			for k, v := range requests(after, before) {
				if writeVerb(k.verb) {
					byKey[k.verb+" "+k.resource+sub(k.subresource)] += v
				}
			}
			var parts []string
			for _, k := range slices.Sorted(maps.Keys(byKey)) {
				parts = append(parts, fmt.Sprintf("%s %.2f", k, byKey[k]/64))
			}
			report("  cell API writes per placement (all clients; the measurement's own are 2 POST and 1 PUT machineinstances, 2 PUT machineinstances/status, "+
				"2 POST networkattachments, 2 PUT networkattachments/status): %s", strings.Join(parts, ", "))
			etcd := etcdRequests(after, before)
			parts = parts[:0]
			total := 0.0
			for _, k := range slices.Sorted(maps.Keys(etcd)) {
				parts = append(parts, fmt.Sprintf("%s %.2f", k, etcd[k]/64))
				total += etcd[k]
			}
			report("  etcd requests per placement (all clients, all types): %.2f: %s", total/64, strings.Join(parts, ", "))
		}
	})

	It("sweeps 100 hosts x 100 instances (10 000 entries; fewer per host with ECTOBASE_CELL_MEASURE_SWEEP_PER_HOST)", func() {
		nHosts, perHost := 100, 100
		if v := os.Getenv("ECTOBASE_CELL_MEASURE_SWEEP_PER_HOST"); v != "" {
			n, err := strconv.Atoi(v)
			Expect(err).NotTo(HaveOccurred())
			perHost = n
		}
		hs := newHosts(nHosts, "1000", "10000Gi")
		for _, h := range hs {
			markReady(ctx, h, metav1.ConditionFalse) // bound by the fixture, never by the scheduler
		}
		start := time.Now()
		var wg sync.WaitGroup
		work := make(chan [2]int)
		for range 8 {
			wg.Go(func() {
				defer GinkgoRecover()
				for w := range work {
					name := fmt.Sprintf("s%d-%d", w[0], w[1])
					inst := &runtimev1alpha1.MachineInstance{
						ObjectMeta: metav1.ObjectMeta{Namespace: ns + "-sweep",
							Labels: map[string]string{runtimev1alpha1.LabelCell: testCell}},
						Spec: runtimev1alpha1.MachineInstanceSpec{
							MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
							Role:       runtimev1alpha1.RoleExecution,
							Class:      runtimev1alpha1.InstanceClass{Name: "c-10m", Resources: resources("10m", "16Mi")},
							CellRef:    &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
							HostRef:    &runtimev1alpha1.HostReference{Name: hs[w[0]]},
						},
					}
					Expect(testenv.CreateBound(ctx, mc, inst)).To(Succeed())
				}
			})
		}
		for i := range nHosts {
			for j := range perHost {
				work <- [2]int{i, j}
			}
		}
		close(work)
		wg.Wait()
		report("sweep fixture: %d hosts x %d instances bound and confirmed in %v", nHosts, perHost, time.Since(start).Round(time.Second))
		s := &hostscheduler.Sweep{Reader: mc, Client: mc}
		var lat []time.Duration
		for range 5 {
			t := time.Now()
			Expect(s.Once(ctx)).To(Succeed())
			lat = append(lat, time.Since(t))
		}
		report("sweep (Once: exact-revision snapshot of instances, records, Hosts and grant copies; classify) over %d entries, 5 runs: p50 %v max %v",
			nHosts*perHost, pct(lat, 0.5).Round(time.Millisecond), pct(lat, 1).Round(time.Millisecond))
	})
})

// requestKey is the labels of apiserver_request_total the measurement
// groups by.
type requestKey struct{ verb, resource, subresource, code string }

var labelRE = regexp.MustCompile(`(\w+)="([^"]*)"`)

// requestCounts parses apiserver_request_total out of a Prometheus text
// exposition.
func requestCounts(text string) map[requestKey]float64 {
	out := map[requestKey]float64{}
	for _, l := range strings.Split(text, "\n") {
		if !strings.HasPrefix(l, "apiserver_request_total{") {
			continue
		}
		head, value, _ := strings.Cut(l, "} ")
		v, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err != nil {
			continue
		}
		var k requestKey
		for _, m := range labelRE.FindAllStringSubmatch(head, -1) {
			switch m[1] {
			case "verb":
				k.verb = m[2]
			case "resource":
				k.resource = m[2]
			case "subresource":
				k.subresource = m[2]
			case "code":
				k.code = m[2]
			}
		}
		out[k] += v
	}
	return out
}

// requests is the delta of apiserver_request_total between two expositions.
func requests(after, before string) map[requestKey]float64 {
	a, b := requestCounts(after), requestCounts(before)
	for k, v := range b {
		a[k] -= v
	}
	return a
}

// etcdRequests is the delta of etcd_request_duration_seconds_count between
// two expositions, by operation.
func etcdRequests(after, before string) map[string]float64 {
	count := func(text string) map[string]float64 {
		out := map[string]float64{}
		for _, l := range strings.Split(text, "\n") {
			if !strings.HasPrefix(l, "etcd_request_duration_seconds_count{") {
				continue
			}
			head, value, _ := strings.Cut(l, "} ")
			v, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
			if err != nil {
				continue
			}
			op := "?"
			for _, m := range labelRE.FindAllStringSubmatch(head, -1) {
				if m[1] == "operation" {
					op = m[2]
				}
			}
			out[op] += v
		}
		return out
	}
	a, b := count(after), count(before)
	for k, v := range b {
		a[k] -= v
	}
	return a
}

func writeVerb(v string) bool {
	switch v {
	case "POST", "PUT", "PATCH", "APPLY", "DELETE", "DELETECOLLECTION":
		return true
	}
	return false
}

func sub(s string) string {
	if s == "" {
		return ""
	}
	return "/" + s
}
