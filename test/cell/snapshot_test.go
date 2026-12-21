// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The allocation sweep's snapshot (cell allocation and fencing design
// §4.11, C7): the kit fork's exact-revision LISTs are verified, not
// assumed. Each check fails on a server that does not honour it, and each
// asserts the returned collection's metadata.resourceVersion. These are
// B7.5 acceptance gates (plan B, B7.4b.12 Steps 0 and 1). The cell is a
// spec's own: a compaction would disturb the suite's.
var _ = Describe("the allocation snapshot's exact-revision LISTs (a B7.5 gate)", Ordered, func() {
	var (
		c   *testenv.Cell
		adm client.Client
	)
	BeforeAll(func() {
		c = testenv.StartCell()
		adm = cellAdmin(c)
	})

	host := func(ctx context.Context, name string) *runtimev1alpha1.Host {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: "pool-a"}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}}
		Expect(adm.Create(ctx, h)).To(Succeed())
		return h
	}
	instance := func(ctx context.Context, ns, name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
		Expect(adm.Create(ctx, inst)).To(Succeed())
		return inst
	}
	exact := func(rev string, opts ...client.ListOption) []client.ListOption {
		return append(opts, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: rev, ResourceVersionMatch: metav1.ResourceVersionMatchExact}})
	}

	It("assigns metadata.uid itself, whatever a create carries", func(ctx SpecContext) {
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "uid-" + uuidShort(), UID: "chosen-by-the-client"},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(adm.Create(ctx, h)).To(Succeed())
		got := &runtimev1alpha1.Host{}
		Expect(adm.Get(ctx, client.ObjectKeyFromObject(h), got)).To(Succeed())
		Expect(got.UID).NotTo(BeEmpty())
		Expect(got.UID).NotTo(Equal(types.UID("chosen-by-the-client")))
	})

	It("answers a LIST at revision R with a collection at exactly R, without the writes that came after", func(ctx SpecContext) {
		ns := "snap-" + uuidShort()
		before := host(ctx, "snap-a-"+uuidShort())
		instance(ctx, ns, "web.e1")

		By("the instances' quorum LIST: its collection's revision is R")
		insts := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, insts)).To(Succeed())
		r := insts.ResourceVersion
		Expect(r).NotTo(BeEmpty())

		By("writes between the LISTs")
		after := host(ctx, "snap-b-"+uuidShort())
		instance(ctx, ns, "web.e2")

		By("the Hosts and the instances at exactly R")
		hosts := &runtimev1alpha1.HostList{}
		Expect(adm.List(ctx, hosts, exact(r)...)).To(Succeed())
		Expect(hosts.ResourceVersion).To(Equal(r), "the collection is at R, not merely answered")
		names := map[string]bool{}
		for _, h := range hosts.Items {
			names[h.Name] = true
		}
		Expect(names).To(HaveKey(before.Name))
		Expect(names).NotTo(HaveKey(after.Name), "a Host created after R")
		again := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, again, exact(r, client.InNamespace(ns))...)).To(Succeed())
		Expect(again.ResourceVersion).To(Equal(r))
		Expect(again.Items).To(HaveLen(1), "an instance created after R")
		recs := &runtimev1alpha1.HostAllocationList{}
		Expect(adm.List(ctx, recs, exact(r)...)).To(Succeed())
		Expect(recs.ResourceVersion).To(Equal(r))
		grants := &runtimev1alpha1.NetworkAttachmentList{}
		Expect(adm.List(ctx, grants, exact(r)...)).To(Succeed())
		Expect(grants.ResourceVersion).To(Equal(r))
	})

	It("keeps every page of a paginated LIST and its continue chain at R", func(ctx SpecContext) {
		ns := "page-" + uuidShort()
		for i := range 12 {
			instance(ctx, ns, "web.e"+strconv.Itoa(i))
		}
		first := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, first, client.InNamespace(ns))).To(Succeed())
		r := first.ResourceVersion
		for i := range 3 {
			instance(ctx, ns, "late.e"+strconv.Itoa(i))
		}

		seen, pages := 0, 0
		page := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, page, exact(r, client.InNamespace(ns), client.Limit(5))...)).To(Succeed())
		for {
			pages++
			Expect(page.ResourceVersion).To(Equal(r), "page %d", pages)
			seen += len(page.Items)
			for _, i := range page.Items {
				Expect(i.Name).NotTo(HavePrefix("late"), "page %d holds a write after R", pages)
			}
			cont := page.Continue
			if cont == "" {
				break
			}
			Expect(pages).To(BeNumerically("<", 10), "the chain ends")
			// A late write between pages, too.
			instance(ctx, ns, "late.p"+strconv.Itoa(pages))
			page = &runtimev1alpha1.MachineInstanceList{}
			Expect(adm.List(ctx, page, client.InNamespace(ns), client.Limit(5), client.Continue(cont))).To(Succeed())
		}
		Expect(seen).To(Equal(12))
		Expect(pages).To(Equal(3))
	})

	// The design asks for 410 here (§4.11, C7). The kit fork may instead
	// serve the exact revision from its watch cache's snapshot after etcd
	// compacted it (recorded in plan B's Deviations): that answer is the
	// state at R, which keeps the snapshot consistent. What it must never
	// answer is a newer or a partial collection.
	It("answers a LIST at a compacted R with 410 or with exactly the state at R, never a newer collection", func(ctx SpecContext) {
		ns := "compact-" + uuidShort()
		instance(ctx, ns, "web.e1")
		insts := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, insts)).To(Succeed())
		r := insts.ResourceVersion
		moved := instance(ctx, ns, "web.e2")

		etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{c.EtcdURL}, DialTimeout: 5 * time.Second})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = etcd.Close() }()
		_, err = etcd.Compact(ctx, int64(rvOf(moved)))
		Expect(err).NotTo(HaveOccurred())

		for _, list := range []client.ObjectList{&runtimev1alpha1.HostList{}, &runtimev1alpha1.HostAllocationList{},
			&runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.MachineInstanceList{}} {
			err := adm.List(ctx, list, exact(r, client.InNamespace(ns))...)
			if err != nil {
				Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "%T at a compacted R: %v", list, err)
				AddReportEntry("compacted R", "410")
				continue
			}
			AddReportEntry("compacted R", "served at R")
			Expect(list.GetResourceVersion()).To(Equal(r), "%T at a compacted R: a collection at another revision", list)
			if l, ok := list.(*runtimev1alpha1.MachineInstanceList); ok {
				var names []string
				for _, i := range l.Items {
					names = append(names, i.Name)
				}
				Expect(names).To(ConsistOf("web.e1"), "the state at R, without the write after it")
			}
		}
	})

	// §7 #30: the sweep's snapshots under concurrent change. A goroutine
	// creates instances, reserves each on one of three hosts, and deletes
	// them with their entries; another compacts the etcd to its current
	// revision; the sweep (Sweep.Once) takes its snapshots through a
	// reader that pages every LIST by 5 and records every page.
	It("accepts only snapshots whose every collection and page is at one revision, and retakes every other (§7 #30)", func(ctx SpecContext) {
		ns := "conc-" + uuidShort()
		hosts := []string{"conc-a-" + uuidShort(), "conc-b-" + uuidShort(), "conc-c-" + uuidShort()}
		for _, n := range hosts {
			host(ctx, n)
			Expect(testenv.ReadyHost(ctx, adm, n)).To(Succeed())
		}
		for i := range 30 {
			instance(ctx, ns, "still.e"+strconv.Itoa(i))
		}
		etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{c.EtcdURL}, DialTimeout: 5 * time.Second})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = etcd.Close() }()

		var rounds atomic.Int64
		wctx, stop := context.WithCancel(ctx)
		var running sync.WaitGroup
		DeferCleanup(func() { stop(); running.Wait() })
		running.Add(2)
		go func() {
			defer GinkgoRecover()
			defer running.Done()
			type reserved struct {
				inst *runtimev1alpha1.MachineInstance
				host string
			}
			var live []reserved
			for i := 0; wctx.Err() == nil; i++ {
				rounds.Add(1)
				inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "churn.e" + strconv.Itoa(i)},
					Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "churn", UID: types.UID("m-churn-" + strconv.Itoa(i))},
						Epoch: 1, Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("1Mi")}}}}
				if adm.Create(wctx, inst) != nil {
					continue
				}
				if h := hosts[i%len(hosts)]; testenv.Reserve(wctx, adm, inst, h) == nil {
					live = append(live, reserved{inst, h})
				}
				if len(live) > 6 {
					old := live[0]
					live = live[1:]
					_ = adm.Delete(wctx, old.inst)
					_ = testenv.Release(wctx, adm, old.inst, old.host)
				}
			}
		}()
		go func() {
			defer GinkgoRecover()
			defer running.Done()
			for wctx.Err() == nil {
				if resp, err := etcd.Get(wctx, "/registry/", clientv3.WithPrefix(), clientv3.WithKeysOnly(), clientv3.WithLimit(1)); err == nil {
					_, _ = etcd.Compact(wctx, resp.Header.Revision)
				}
				select {
				case <-wctx.Done():
				case <-time.After(200 * time.Millisecond):
				}
			}
		}()

		// Besides the compactor, faults injected by attempt: a page answered
		// at a later revision, a page refused 410, and a compaction to the
		// current revision between pages.
		pages := &pageRecorder{Reader: adm, limit: 5, etcd: etcd, fault: func(attempt, page int) string {
			switch {
			case attempt%4 == 1 && page == 2:
				return "mismatch"
			case attempt%4 == 2 && page == 1:
				return "gone"
			case attempt%4 == 3 && page == 1:
				return "compact"
			}
			return ""
		}}
		sweep := &hostscheduler.Sweep{Reader: pages, Client: adm}
		var accepted, retaken, failed, checked int
		for pass := range 25 {
			from := pages.count()
			err := sweep.Once(ctx)
			attempts := pages.attempts(from)
			Expect(attempts).NotTo(BeEmpty(), "pass %d", pass)
			for _, a := range attempts[:len(attempts)-1] {
				Expect(a.failed()).To(BeTrue(), "pass %d: an attempt was retaken although it was consistent: %v", pass, a)
				retaken++
			}
			last := attempts[len(attempts)-1]
			if err != nil {
				// Every attempt failed: no classification, an error.
				Expect(last.failed()).To(BeTrue(), "pass %d: %v", pass, err)
				failed++
				continue
			}
			accepted++
			Expect(last.failed()).To(BeFalse(), "pass %d: a snapshot was accepted from a failed attempt", pass)
			rev := last.pages[0].rv
			kinds := map[string]bool{}
			for _, p := range last.pages {
				Expect(p.rv).To(Equal(rev), "pass %d: %s page answered at %s, the snapshot at %s", pass, p.kind, p.rv, rev)
				kinds[p.kind] = true
			}
			Expect(kinds).To(HaveLen(4), "pass %d: the instances, records, Hosts and grant copies", pass)
			if pages.matchEtcd(ctx, etcd, last) {
				checked++
			}
		}
		stop()
		running.Wait()
		summary := fmt.Sprintf("accepted %d, retaken %d, failed %d, checked against etcd at R %d; faults %v; writer rounds %d",
			accepted, retaken, failed, checked, pages.injected, rounds.Load())
		AddReportEntry("§7 #30", summary)
		GinkgoWriter.Println(summary)
		Expect(accepted).To(BeNumerically(">", 0))
		Expect(retaken).To(BeNumerically(">", 0), "the injected faults are retaken")
		Expect(rounds.Load()).To(BeNumerically(">", 10), "the writer wrote throughout")
		recs := &runtimev1alpha1.HostAllocationList{}
		Expect(adm.List(ctx, recs)).To(Succeed())
		for _, r := range recs.Items {
			if slices.Contains(hosts, r.Name) {
				Expect(r.Spec.Quarantine).To(BeNil(), "%s: no classification quarantined a consistent host", r.Name)
			}
		}
	})
})

// pageRecorder is a reader whose every LIST is paged by limit and recorded
// page by page (§7 #30): the sweep's snapshots go through it.
type pageRecorder struct {
	client.Reader
	limit int64
	// fault, if set, is asked before the page-th page (from 0) of the
	// attempt-th snapshot attempt (from 0) is listed: "mismatch" answers
	// it at a later revision (the collection's resourceVersion moved
	// on), "gone" refuses it 410, "compact" compacts the etcd to its
	// current revision first, anything else lists it as it is.
	fault func(attempt, page int) string
	etcd  *clientv3.Client

	mu       sync.Mutex
	pages    []listedPage
	attempt  int
	page     int
	injected map[string]int
}

// listedPage is one LIST answered (or refused): its kind, whether it began
// a snapshot attempt (a quorum LIST: no revision, no continue token), the
// revision its collection was answered at, and the keys it held.
type listedPage struct {
	kind  string
	fresh bool
	rv    string
	err   error
	keys  []string
}

// attempt is the pages of one snapshot attempt, from its quorum LIST on.
type attempt struct{ pages []listedPage }

func (a attempt) failed() bool {
	return slices.ContainsFunc(a.pages, func(p listedPage) bool { return p.err != nil || p.rv != a.pages[0].rv })
}

func (r *pageRecorder) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	opts = append(opts, client.Limit(r.limit))
	o := (&client.ListOptions{}).ApplyOptions(opts)
	fresh := o.Continue == "" && (o.Raw == nil || o.Raw.ResourceVersion == "")
	r.mu.Lock()
	if fresh && len(r.pages) > 0 {
		r.attempt++
		r.page = 0
	}
	fault := ""
	if r.fault != nil {
		fault = r.fault(r.attempt, r.page)
	}
	r.page++
	if r.injected == nil {
		r.injected = map[string]int{}
	}
	r.injected[fault]++
	r.mu.Unlock()
	var err error
	switch fault {
	case "gone":
		err = apierrors.NewResourceExpired("injected: the revision is compacted")
	case "compact":
		if resp, gerr := r.etcd.Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithKeysOnly(), clientv3.WithLimit(1)); gerr == nil {
			_, _ = r.etcd.Compact(ctx, resp.Header.Revision)
		}
		fallthrough
	default:
		err = r.Reader.List(ctx, list, opts...)
	}
	p := listedPage{kind: fmt.Sprintf("%T", list), fresh: fresh, err: err}
	if err == nil {
		if fault == "mismatch" {
			rv, _ := strconv.ParseUint(list.GetResourceVersion(), 10, 64)
			list.SetResourceVersion(strconv.FormatUint(rv+1, 10))
		}
		p.rv = list.GetResourceVersion()
		items, _ := meta.ExtractList(list)
		for _, it := range items {
			if m, ok := it.(metav1.Object); ok {
				p.keys = append(p.keys, m.GetNamespace()+"/"+m.GetName())
			}
		}
	}
	r.mu.Lock()
	r.pages = append(r.pages, p)
	r.mu.Unlock()
	return err
}

func (r *pageRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pages)
}

// attempts splits the pages recorded from the from-th on into attempts.
func (r *pageRecorder) attempts(from int) []attempt {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []attempt
	for _, p := range r.pages[from:] {
		if p.fresh || len(out) == 0 {
			out = append(out, attempt{})
		}
		out[len(out)-1].pages = append(out[len(out)-1].pages, p)
	}
	return out
}

// matchEtcd checks the instances and records attempt a listed against the
// cell's etcd at a's revision, if etcd still has it: true once checked.
func (r *pageRecorder) matchEtcd(ctx context.Context, etcd *clientv3.Client, a attempt) bool {
	GinkgoHelper()
	rev, err := strconv.ParseInt(a.pages[0].rv, 10, 64)
	Expect(err).NotTo(HaveOccurred())
	for kind, resource := range map[string]string{"*v1alpha1.MachineInstanceList": "machineinstances", "*v1alpha1.HostAllocationList": "hostallocations"} {
		prefix := "/registry/" + runtimev1alpha1.SchemeGroupVersion.Group + "/" + resource + "/"
		resp, err := etcd.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly(), clientv3.WithRev(rev))
		if err != nil {
			Expect(err.Error()).To(ContainSubstring("compacted"))
			return false
		}
		var want, got []string
		for _, kv := range resp.Kvs {
			key := strings.TrimPrefix(string(kv.Key), prefix)
			if !strings.Contains(key, "/") {
				key = "/" + key
			}
			want = append(want, key)
		}
		for _, p := range a.pages {
			if p.kind == kind {
				got = append(got, p.keys...)
			}
		}
		Expect(got).To(ConsistOf(want), "%s at revision %d", kind, rev)
	}
	return true
}
