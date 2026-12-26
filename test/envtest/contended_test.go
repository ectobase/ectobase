// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/index/indextest"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The contended specs of the cell allocation and fencing design (§7 #2,
// 2b, 3, 4, 5; B7.4c.3) on the cell split's cell: two hosts of one cpu,
// the second filled, so the cell has exactly one free slot, on the first
// (H). Each spec starts its own cell schedulers; none runs between specs.

// inFlight sends a process's matching writes detached from their caller:
// a write already on its way is not withdrawn when its caller gives up
// (its process lost the lead and stopped), as a request in flight reaches
// the server all the same. Each answer is recorded.
type inFlight struct {
	match func(*http.Request) bool
	mu    sync.Mutex
	got   []string // "<method> <path> <status or error> <body>"
}

// outOfTime matches the answer to a write that was paused past its request timeout: 504,
// or a stream that the server reset, as its handler had begun to answer. The write may go
// on in the server all the same: what became of it is seen on the object.
const outOfTime = `(504 |stream error: .*INTERNAL_ERROR)`

func (f *inFlight) answers() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.got)
}

func (f *inFlight) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripper(func(r *http.Request) (*http.Response, error) {
		if !f.match(r) {
			return rt.RoundTrip(r)
		}
		type result struct {
			resp *http.Response
			err  error
		}
		done := make(chan result, 1)
		out := r.Clone(context.WithoutCancel(r.Context()))
		go func() {
			resp, err := rt.RoundTrip(out)
			answer := r.Method + " " + r.URL.Path + " "
			if err != nil {
				answer += err.Error()
			} else {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				resp.Body = io.NopCloser(bytes.NewReader(body))
				answer += strconv.Itoa(resp.StatusCode) + " " + string(body)
			}
			f.mu.Lock()
			f.got = append(f.got, answer)
			f.mu.Unlock()
			done <- result{resp, err}
		}()
		select {
		case res := <-done:
			return res.resp, res.err
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})
}

// writeToRecord matches a write of host's allocation record.
func writeToRecord(host string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return (r.Method == http.MethodPut || r.Method == http.MethodPatch) && strings.HasSuffix(r.URL.Path, "/hostallocations/"+host)
	}
}

// bodyHas matches a request whose body contains s; the body is read from
// its copy (GetBody), never consumed.
func bodyHas(s func() string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		want := s()
		if want == "" || r.GetBody == nil {
			return false
		}
		body, err := r.GetBody()
		if err != nil {
			return false
		}
		defer func() { _ = body.Close() }()
		b, _ := io.ReadAll(body)
		return bytes.Contains(b, []byte(want))
	}
}

// entryIn matches a write of an allocation record whose entries hold one of
// instance uid (its body, read from its copy; never its managed fields,
// which keep a removed entry's key).
func entryIn(uid func() string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		if r.GetBody == nil {
			return false
		}
		body, err := r.GetBody()
		if err != nil {
			return false
		}
		defer func() { _ = body.Close() }()
		rec := &runtimev1alpha1.HostAllocation{}
		if json.NewDecoder(body).Decode(rec) != nil {
			return false
		}
		return slices.ContainsFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return string(e.InstanceUID) == uid() })
	}
}

func both(a, b func(*http.Request) bool) func(*http.Request) bool {
	return func(r *http.Request) bool { return a(r) && b(r) }
}

func either(a, b func(*http.Request) bool) func(*http.Request) bool {
	return func(r *http.Request) bool { return a(r) || b(r) }
}

// allocationMonitor checks the allocation invariants of a cell's hosts at
// every change of an instance copy or a record it sees (design §7 #2: "at
// every observed point"): each check reads a consistent snapshot (a quorum
// LIST of the instances at revision R, then the records at exactly R), so
// a record and the bindings it backs are compared at one revision. For
// each record of a watched host: Σ of its entries ≤ its capacity, no
// instance has two entries, the instances bound to its incarnation fit its
// capacity, and, while the record is its Host's current incarnation's,
// each of them has an entry.
type allocationMonitor struct {
	c     client.WithWatch
	hosts []string

	mu         sync.Mutex
	violations []string
	checks     int
}

// monitorAllocations starts an allocationMonitor of hosts (every host if
// none) through c, a cell admin's client, until the spec ends.
func monitorAllocations(c client.WithWatch, hosts ...string) *allocationMonitor {
	ctx, cancel := context.WithCancel(context.Background())
	m := &allocationMonitor{c: c, hosts: hosts}
	changed := make(chan struct{}, 1)
	poke := func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	watching := sync.WaitGroup{}
	for _, list := range []client.ObjectList{&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.HostAllocationList{}} {
		watching.Add(1)
		go func() {
			defer GinkgoRecover()
			defer watching.Done()
			for ctx.Err() == nil {
				w, err := c.Watch(ctx, list)
				if err != nil {
					continue
				}
				for range w.ResultChan() {
					poke()
				}
				w.Stop()
			}
		}()
	}
	checking := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(checking)
		m.check(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case <-changed:
				m.check(ctx)
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-checking
		watching.Wait()
	})
	return m
}

// check takes a snapshot and records each invariant it breaks.
func (m *allocationMonitor) check(ctx context.Context) {
	var (
		instances runtimev1alpha1.MachineInstanceList
		records   runtimev1alpha1.HostAllocationList
		hosts     runtimev1alpha1.HostList
	)
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil || attempt == 10 {
			return
		}
		if err := m.c.List(ctx, &instances); err != nil {
			continue
		}
		at := &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: instances.ResourceVersion, ResourceVersionMatch: metav1.ResourceVersionMatchExact}}
		if err := m.c.List(ctx, &records, at); err != nil || records.ResourceVersion != instances.ResourceVersion {
			continue
		}
		if err := m.c.List(ctx, &hosts, at); err != nil || hosts.ResourceVersion != instances.ResourceVersion {
			continue
		}
		break
	}
	current := map[string]types.UID{}
	for _, h := range hosts.Items {
		current[h.Name] = h.UID
	}
	var broken []string
	for _, rec := range records.Items {
		if len(m.hosts) > 0 && !slices.Contains(m.hosts, rec.Name) {
			continue
		}
		capacity := corev1.ResourceList{corev1.ResourceCPU: rec.Spec.Capacity.CPU, corev1.ResourceMemory: rec.Spec.Capacity.Memory}
		reserved, bound := corev1.ResourceList{}, corev1.ResourceList{}
		entries := map[types.UID]int{}
		for _, e := range rec.Spec.Entries {
			hostscheduler.AddUsage(map[string]corev1.ResourceList{"": reserved}, "", e.Resources)
			entries[e.InstanceUID]++
			if entries[e.InstanceUID] == 2 {
				broken = append(broken, fmt.Sprintf("%s: two entries of instance %s/%s", rec.Name, e.Instance.Namespace, e.Instance.Name))
			}
		}
		for _, inst := range instances.Items {
			ref := inst.Spec.HostRef
			if ref == nil || ref.Name != rec.Name || ref.UID != rec.Spec.HostUID {
				continue
			}
			hostscheduler.AddUsage(map[string]corev1.ResourceList{"": bound}, "", inst.Spec.Class.Resources)
			// A retired record (its Host gone or recreated) releases the
			// entries of the copies bound to it once no computelet holds
			// them (§4.6 item 5): an entry is owed only on a current one.
			if entries[inst.UID] == 0 && current[rec.Name] == rec.Spec.HostUID {
				broken = append(broken, fmt.Sprintf("%s: instance %s/%s is bound to it without an entry", rec.Name, inst.Namespace, inst.Name))
			}
		}
		for _, sum := range []struct {
			what string
			used corev1.ResourceList
		}{{"its entries", reserved}, {"the instances bound to it", bound}} {
			for r, limit := range capacity {
				if used := sum.used[r]; used.Cmp(limit) > 0 {
					broken = append(broken, fmt.Sprintf("%s: %s hold %s %s, over its capacity %s", rec.Name, sum.what, used.String(), r, limit.String()))
				}
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checks++
	for _, b := range broken {
		m.violations = append(m.violations, "at revision "+instances.ResourceVersion+": "+b)
	}
}

// Violations are the broken invariants seen so far; Checks how many
// snapshots were checked.
func (m *allocationMonitor) Violations() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.violations)
}

func (m *allocationMonitor) Checks() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.checks
}

// expectHeld asserts m saw no broken invariant, in at least one snapshot.
func (m *allocationMonitor) expectHeld() {
	GinkgoHelper()
	Eventually(m.Checks).Should(BeNumerically(">", 0), "the monitor checked a snapshot")
	Expect(m.Violations()).To(BeEmpty(), "the allocation invariants held at every observed point")
}

// staleClient serves the instance copies and allocation records of a
// snapshot taken earlier (the design's stale-cache injection, §7
// Mechanisms) and passes every other read, and every write, to Client.
type staleClient struct {
	client.Client
	instances runtimev1alpha1.MachineInstanceList
	records   runtimev1alpha1.HostAllocationList
}

func (s staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	var found client.Object
	switch obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		for i := range s.instances.Items {
			if client.ObjectKeyFromObject(&s.instances.Items[i]) == key {
				found = &s.instances.Items[i]
			}
		}
	case *runtimev1alpha1.HostAllocation:
		for i := range s.records.Items {
			if s.records.Items[i].Name == key.Name {
				found = &s.records.Items[i]
			}
		}
	default:
		return s.Client.Get(ctx, key, obj, opts...)
	}
	if found == nil {
		return apierrors.NewNotFound(runtimev1alpha1.Resource("stale"), key.Name)
	}
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		found.(*runtimev1alpha1.MachineInstance).DeepCopyInto(o)
	case *runtimev1alpha1.HostAllocation:
		found.(*runtimev1alpha1.HostAllocation).DeepCopyInto(o)
	}
	return nil
}

func (s staleClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := (&client.ListOptions{}).ApplyOptions(opts)
	switch l := list.(type) {
	case *runtimev1alpha1.MachineInstanceList:
		l.Items = nil
		for _, inst := range s.instances.Items {
			if (o.Namespace == "" || inst.Namespace == o.Namespace) && (o.LabelSelector == nil || o.LabelSelector.Matches(labels.Set(inst.Labels))) {
				l.Items = append(l.Items, *inst.DeepCopy())
			}
		}
		return nil
	case *runtimev1alpha1.HostAllocationList:
		s.records.DeepCopyInto(l)
		return nil
	}
	return s.Client.List(ctx, list, opts...)
}

// contendedSpecs are §7 #2, 2b, 3, 4, 5, 18 and 19 on the cell split's cell
// (see the Describe "the cell split"): env returns its cell and a cell
// admin's client, cell its cell, free the host with the cell's one free
// slot, and filled the host its filler (failover-filler/filler) fills.
// The first scheduler of a spec (L1) and its pauses use the cell's first
// cell-apiserver, every other its last (§7 #8: on a cell of two
// replicas, L1 and L2 write through different ones). only, if given,
// names the specs to run (by their §7 number).
func contendedSpecs(env func() (*testenv.Cell, client.WithWatch), cell, free, filled string, only ...string) {
	fillerKey := client.ObjectKey{Namespace: "failover-filler", Name: "filler.e1"}
	it := func(number, text string, body func(SpecContext)) {
		if len(only) == 0 || slices.Contains(only, number) {
			It(text, body)
		}
	}
	short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond}
	// For the one that takes over, after which nobody does: a stall of etcd for
	// a second or two on a busy machine must not cost it the lead.
	patient := testenv.CellProcessOptions{LeaseDuration: 6 * time.Second, RenewDeadline: 4 * time.Second, RetryPeriod: 200 * time.Millisecond}

	var (
		cellEnv *testenv.Cell
		admin   client.WithWatch
		ns      string
	)
	BeforeEach(func(ctx SpecContext) {
		cellEnv, admin = env()
		ns = names.SimpleNameGenerator.GenerateName("contended-")
		By("the free host's record holds no entry: what earlier specs left is released")
		Eventually(func(g Gomega) {
			rec := &runtimev1alpha1.HostAllocation{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: free}, rec)).To(Succeed())
			kept := slices.DeleteFunc(slices.Clone(rec.Spec.Entries), func(e runtimev1alpha1.AllocationEntry) bool {
				inst := &runtimev1alpha1.MachineInstance{}
				err := admin.Get(ctx, client.ObjectKey{Namespace: e.Instance.Namespace, Name: e.Instance.Name}, inst)
				return apierrors.IsNotFound(err) || (err == nil && inst.UID != e.InstanceUID)
			})
			if len(kept) != len(rec.Spec.Entries) {
				rec.Spec.Entries = kept
				g.Expect(admin.Update(ctx, rec)).To(Succeed())
			}
			g.Expect(rec.Spec.Entries).To(BeEmpty())
		}).Should(Succeed())
	})

	newInstance := func(ctx context.Context, name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := failoverInstance(ns, name, cell)
		Expect(admin.Create(ctx, inst)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(admin.Delete(ctx, inst))).To(Succeed())
			Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}).
				Should(Satisfy(apierrors.IsNotFound))
		})
		return inst
	}
	instance := func(ctx context.Context, g Gomega, name string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, inst)).To(Succeed())
		return inst
	}
	hostOf := func(ctx context.Context, name string) func(g Gomega) string {
		return func(g Gomega) string {
			if ref := instance(ctx, g, name).Spec.HostRef; ref != nil {
				return ref.Name
			}
			return ""
		}
	}
	entriesOn := func(ctx context.Context, g Gomega, host string) []runtimev1alpha1.AllocationEntry {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return rec.Spec.Entries
	}
	noFit := func(ctx context.Context, name string) func(g Gomega) {
		return func(g Gomega) {
			c := meta.FindStatusCondition(instance(ctx, g, name).Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
		}
	}
	// lead runs a cell scheduler with o and waits until it leads; it
	// returns the process and its election holder.
	lead := func(ctx context.Context, o testenv.CellProcessOptions) (*testenv.Process, string) {
		GinkgoHelper()
		before := electionHolder(ctx, admin)
		p := testenv.RunCellScheduler(cellEnv, scheme, o)
		DeferCleanup(p.Stop)
		var holder string
		Eventually(func() string {
			holder = electionHolder(ctx, admin)
			return holder
		}).WithTimeout(30*time.Second).ShouldNot(BeElementOf(before, ""), "the scheduler leads")
		return p, holder
	}
	// follow runs a cell scheduler with o while another leads.
	follow := func(o testenv.CellProcessOptions) *testenv.Process {
		p := testenv.RunCellScheduler(cellEnv, scheme, o)
		DeferCleanup(p.Stop)
		return p
	}
	// depose cuts leader off (its requests are held), waits until another
	// scheduler leads, and until leader stopped.
	depose := func(ctx context.Context, leader *testenv.Process, holder string) {
		GinkgoHelper()
		leader.Pause()
		Eventually(electionHolder).WithArguments(ctx, admin).WithTimeout(30*time.Second).ShouldNot(BeElementOf(holder, ""), "the follower leads")
		Eventually(leader.Exited()).WithTimeout(30*time.Second).Should(BeClosed(), "the deposed leader stops")
	}
	// withOn is o for a scheduler writing through cell-apiserver c, its
	// transport wrapped by wraps; with writes through the first, L1's.
	withOn := func(c *testenv.Cell, o testenv.CellProcessOptions, keep bool, wraps ...func(http.RoundTripper) http.RoundTripper) testenv.CellProcessOptions {
		o.KeepLeadOnStop = keep
		o.Config = c.SchedulerConfig()
		for _, w := range wraps {
			o.Config.Wrap(w)
		}
		return o
	}
	with := func(o testenv.CellProcessOptions, keep bool, wraps ...func(http.RoundTripper) http.RoundTripper) testenv.CellProcessOptions {
		return withOn(cellEnv, o, keep, wraps...)
	}
	// second is the cell-apiserver every process but L1 writes through:
	// the cell's last.
	second := func() *testenv.Cell {
		rs := cellEnv.Replicas()
		return rs[len(rs)-1]
	}

	// §7 #2 ("b-first"; the PIt of B7.4a): L1's bind of a passed admission
	// with L1's token current and waits before its commit; L1 is deposed;
	// b is created. a's Reserved entry keeps b off H. The bind then
	// commits (a on H, its entry confirmed once by L2) or 409s.
	it("2", "keeps b off the host while a deposed scheduler's admitted bind of a is paused before its commit (§7 #2)", func(ctx SpecContext) {
		mon := monitorAllocations(admin, free)
		l1Bind := &inFlight{match: writeTo("a.e1")}
		l1, holder := lead(ctx, with(short, true, l1Bind.wrap))
		pause := cellEnv.ArmPause("machineinstances/a.e1;holder=" + holder)
		// L2 can never write a (the gate of §7 #2 for L2, never opened):
		// whatever it decides about a, only L1's paused bind can bind it.
		follow(withOn(second(), patient, false, refuse(writeToAny("a.e1"))))

		By("L1 reserves a on " + free + " and binds it: the bind is admitted and paused")
		a := newInstance(ctx, "a.e1")
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		Expect(entriesOn(ctx, Default, free)).To(ConsistOf(And(HaveField("InstanceUID", a.UID), HaveField("State", runtimev1alpha1.AllocationReserved))))

		By("L1 is deposed; L2 leads and is asked to place b")
		depose(ctx, l1, holder)
		newInstance(ctx, "b.e1")
		Eventually(noFit(ctx, "b.e1")).WithTimeout(30 * time.Second).Should(Succeed())
		Expect(hostOf(ctx, "b.e1")(Default)).To(BeEmpty())

		By("the paused bind goes on")
		pause.Release()
		Eventually(l1Bind.answers).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
		answer := l1Bind.answers()[0]
		Expect(answer).To(MatchRegexp(`^\S+ \S+ (200|201|409) `), "the late bind commits or is refused for a's revision")
		if !strings.Contains(answer, " 409 ") {
			Eventually(hostOf(ctx, "a.e1")).Should(Equal(free))
			Eventually(func(g Gomega) {
				g.Expect(entriesOn(ctx, g, free)).To(ConsistOf(And(HaveField("InstanceUID", a.UID), HaveField("State", runtimev1alpha1.AllocationBound))),
					"L2 confirms a's entry, once")
			}).WithTimeout(30 * time.Second).Should(Succeed())
		}
		Consistently(hostOf(ctx, "b.e1")).WithTimeout(2 * time.Second).Should(BeEmpty())
		mon.expectHeld()
	})

	// §7 #2b: L1's reservation of a passed admission and waits before its
	// commit; L1 is deposed; L2 reserves b on H and binds it. L1's
	// reservation then fails (the record moved; a retry would re-run the
	// token check) or commits within capacity, never both over it.
	it("2b", "refuses a deposed scheduler's paused reservation once the new leader reserved the slot, or commits it within capacity (§7 #2b)", func(ctx SpecContext) {
		mon := monitorAllocations(admin, free)
		l1Reserve := &inFlight{match: writeToRecord(free)}
		l1, holder := lead(ctx, with(short, true, l1Reserve.wrap))
		pause := cellEnv.ArmPause("hostallocations/" + free + ";holder=" + holder)
		// L2 never reserves or binds a: b is what it places.
		var aUID atomic.Value
		aUID.Store("")
		follow(withOn(second(), patient, false, refuse(either(writeToAny("a.e1"), both(writeToRecord(free), bodyHas(func() string { return aUID.Load().(string) }))))))

		By("L1 reserves a on " + free + ": the record write is admitted and paused")
		a := newInstance(ctx, "a.e1")
		aUID.Store(string(a.UID))
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())

		By("L1 is deposed; L2 reserves b on " + free + " and binds it")
		depose(ctx, l1, holder)
		b := newInstance(ctx, "b.e1")
		Eventually(hostOf(ctx, "b.e1")).WithTimeout(30 * time.Second).Should(Equal(free))

		By("the paused reservation goes on")
		pause.Release()
		Eventually(l1Reserve.answers).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
		Expect(l1Reserve.answers()[0]).To(MatchRegexp(`^\S+ \S+ (409|403) `), "the record moved under it: refused")
		Consistently(func(g Gomega) {
			g.Expect(hostOf(ctx, "a.e1")(g)).To(BeEmpty())
			g.Expect(entriesOn(ctx, g, free)).To(ConsistOf(HaveField("InstanceUID", b.UID)))
		}).WithTimeout(2 * time.Second).Should(Succeed())
		mon.expectHeld()
	})

	// §7 #3: a new leader whose cache predates a's committed bind on H
	// (stale-cache injection: instance and record reads from a snapshot,
	// the uncached reader real) reconciles b: its reservation on H is
	// refused for capacity, and b is not placed on H.
	it("3", "keeps b off the host when the new leader's cache predates a's committed bind (§7 #3)", func(ctx SpecContext) {
		mon := monitorAllocations(admin, free)
		a := newInstance(ctx, "a.e1")
		b := newInstance(ctx, "b.e1")
		snap := staleClient{}
		Expect(admin.List(ctx, &snap.instances)).To(Succeed())
		Expect(admin.List(ctx, &snap.records)).To(Succeed())

		By("L1 (the previous leader) binds a to " + free + " after the snapshot")
		Expect(testenv.BindReserved(ctx, admin, a, free)).To(Succeed())

		By("L2 reconciles b with the snapshot as its cache")
		fenced, err := client.New(cellEnv.Fenced(ctx, cellEnv.SchedulerConfig(), policy.GroupCellScheduler), client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		snap.Client = fenced
		r := &hostscheduler.Reconciler{Client: indexed(snap), APIReader: fenced, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config: cellconfig.NewReader(admin).Get}
		// The reconciler counts a host once it saw its Lease renewed: one
		// pass sees the Lease, the next after a renewal sees it live.
		lease := func() string {
			l := &coordinationv1.Lease{}
			Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: free}, l)).To(Succeed())
			return l.Spec.RenewTime.String()
		}
		req := reconcileRequest(b)
		for pass := range 2 {
			seen := lease()
			_, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred(), "pass %d", pass)
			Eventually(lease).ShouldNot(Equal(seen), "a renewal of %s's Lease", free)
		}
		Expect(hostOf(ctx, "b.e1")(Default)).To(BeEmpty(), "b is not placed on "+free)
		Eventually(noFit(ctx, "b.e1")).Should(Succeed())
		Expect(entriesOn(ctx, Default, free)).To(ConsistOf(HaveField("InstanceUID", a.UID)), "only a holds "+free)
		mon.expectHeld()
	})

	// §7 #4: two reservations on H sent at once, both on the record's
	// revision r: exactly one commits, the other 409s, and its retry is
	// refused for capacity; only the reserved instance can be bound.
	it("4", "admits exactly one of two reservations of the last cpu sent on one record revision (§7 #4)", func(ctx SpecContext) {
		mon := monitorAllocations(admin, free)
		a, b := newInstance(ctx, "a.e1"), newInstance(ctx, "b.e1")
		base := &runtimev1alpha1.HostAllocation{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: free}, base)).To(Succeed())
		reserving := func(rec *runtimev1alpha1.HostAllocation, inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.HostAllocation {
			rec = rec.DeepCopy()
			rec.Spec.Entries = append(rec.Spec.Entries, runtimev1alpha1.AllocationEntry{
				InstanceUID: inst.UID, Epoch: inst.Spec.Epoch,
				Instance:   runtimev1alpha1.AllocationInstance{Namespace: inst.Namespace, Name: inst.Name},
				MachineUID: inst.Spec.MachineRef.UID, Resources: inst.Spec.Class.Resources,
				State: runtimev1alpha1.AllocationReserved, InstanceResourceVersion: inst.ResourceVersion, ReservedAt: new(metav1.Now()),
			})
			return rec
		}
		// Each through a cell-apiserver of its own when there are two (§7 #8).
		secondAdmin, err := client.New(second().AdminConfig(), client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		through := []client.Client{admin, secondAdmin}
		start := make(chan struct{})
		errs := make([]error, 2)
		var sent sync.WaitGroup
		for i, inst := range []*runtimev1alpha1.MachineInstance{a, b} {
			sent.Add(1)
			go func() {
				defer GinkgoRecover()
				defer sent.Done()
				<-start
				errs[i] = through[i].Update(ctx, reserving(base, inst))
			}()
		}
		close(start)
		sent.Wait()
		Expect(errs).To(ContainElement(BeNil()), "one reservation commits")
		Expect(errs).To(ContainElement(Satisfy(apierrors.IsConflict)), "the other 409s: %v", errs)
		winner, loser := a, b
		if errs[0] != nil {
			winner, loser = b, a
		}

		By("the loser's retry, on the record as it is now, is refused for capacity")
		Expect(admin.Get(ctx, client.ObjectKey{Name: free}, base)).To(Succeed())
		err = admin.Update(ctx, reserving(base, loser))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("capacity"))

		By("only the reserved instance binds")
		bind := func(inst *runtimev1alpha1.MachineInstance) error {
			ref, err := testenv.HostRef(ctx, admin, free)
			Expect(err).NotTo(HaveOccurred())
			return admin.Apply(ctx, runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithResourceVersion(inst.ResourceVersion).
				WithLabels(map[string]string{runtimev1alpha1.LabelHost: free}).
				WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(free).WithUID(ref.UID).WithGeneration(ref.Generation))),
				client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership)
		}
		Expect(bind(winner)).To(Succeed())
		Expect(apierrors.IsForbidden(bind(loser))).To(BeTrue(), "a bind without a reservation")
		on := &runtimev1alpha1.MachineInstanceList{}
		Expect(admin.List(ctx, on, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelHost: free})).To(Succeed())
		Expect(on.Items).To(ConsistOf(HaveField("UID", winner.UID)))
		mon.expectHeld()
	})

	// §7 #5: the leader crashes right after its reservation of a on H,
	// before binding it; the standby takes over once the kept election
	// Lease expired. The entry is adopted (a bound to H on it) or voided
	// and re-reserved; no entry outlives its instance's binding elsewhere.
	it("5", "adopts or voids the reservation of a scheduler that crashed before binding (§7 #5)", func(ctx SpecContext) {
		mon := monitorAllocations(admin, free)
		crashing := with(short, true)
		crashing.CrashAfter = hostscheduler.StepReserve
		l1, holder := lead(ctx, crashing)
		follow(withOn(second(), patient, false))

		a := newInstance(ctx, "a.e1")
		Eventually(l1.Exited()).WithTimeout(30 * time.Second).Should(BeClosed())
		Expect(l1.Killed()).To(BeTrue(), "L1 crashed after its reservation")
		Expect(hostOf(ctx, "a.e1")(Default)).To(BeEmpty(), "before binding")

		By("L2 takes over and binds a on the reservation")
		Eventually(electionHolder).WithArguments(ctx, admin).WithTimeout(30 * time.Second).ShouldNot(BeElementOf(holder, ""))
		Eventually(hostOf(ctx, "a.e1")).WithTimeout(30 * time.Second).Should(Equal(free))
		Eventually(func(g Gomega) {
			g.Expect(entriesOn(ctx, g, free)).To(ConsistOf(And(HaveField("InstanceUID", a.UID), HaveField("State", runtimev1alpha1.AllocationBound))))
		}).WithTimeout(30 * time.Second).Should(Succeed())
		mon.expectHeld()
	})

	// §7 #18: L2's void of a's reservation races L1's bind of a, admitted
	// and paused before its commit. The scheduler voids a Reserved entry of
	// a retired record (design §4.6, "the same race across a Host
	// recreation"; §4.14): H is recreated while the bind is paused, and L2
	// retires H's record of the old incarnation. Separate transport gates
	// hold L2's HostScheduled=False/ReservationVoided write of a and its
	// removal of a's entry. Order A releases the void first: it commits,
	// the entry stays, L1's bind is refused, and only then is the entry
	// removed. Order B releases L1's bind first: it commits, to the old
	// incarnation; L2's void is refused for its precondition, and L2
	// releases the entry as the bound copy's of a retired record. While L1's
	// bind can still commit, a's entry is in the record; b is placed on H
	// only once the old incarnation's record is gone.
	for _, order := range []string{"A", "B"} {
		it("18", "keeps a's entry while the bind it backs can still commit, when a void races that bind, order "+order+" (§7 #18)", func(ctx SpecContext) {
			mon := monitorAllocations(admin, free)
			l1Bind := &inFlight{match: writeTo("a.e1")}
			l1, holder := lead(ctx, with(short, true, l1Bind.wrap))
			pause := cellEnv.ArmPause("machineinstances/a.e1;holder=" + holder)
			var aUID atomic.Value
			aUID.Store("")
			uidOfA := func() string { return aUID.Load().(string) }
			voidOfA := both(writeToStatus("a.e1"), bodyHas(func() string { return runtimev1alpha1.ReasonReservationVoided }))
			void := newGate(voidOfA)
			DeferCleanup(void.release)
			// The removal: L2's write of H's record without a's entry, once
			// the void is let go. Until then nothing holds it: a removal sent
			// before the void committed would reach the record.
			var voidReleased atomic.Bool
			removal := newGate(func(r *http.Request) bool {
				return voidReleased.Load() && writeToRecord(free)(r) && !entryIn(uidOfA)(r)
			})
			DeferCleanup(removal.release)
			// L2 writes a only to void it: its bind, and every other write of
			// a, is refused (the gate of §7 #2 for L2, never opened).
			follow(withOn(second(), patient, false, void.wrap, removal.wrap,
				refuse(func(r *http.Request) bool { return writeToAny("a.e1")(r) && !voidOfA(r) })))

			By("L1 reserves a on " + free + " and binds it: the bind is admitted and paused")
			a := newInstance(ctx, "a.e1")
			aUID.Store(string(a.UID))
			Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
			entryOfA := func(g Gomega) []runtimev1alpha1.AllocationEntry {
				return slices.DeleteFunc(entriesOn(ctx, g, free), func(e runtimev1alpha1.AllocationEntry) bool { return e.InstanceUID != a.UID })
			}
			Expect(entryOfA(Default)).To(ConsistOf(HaveField("State", runtimev1alpha1.AllocationReserved)))
			old := &runtimev1alpha1.HostAllocation{}
			Expect(admin.Get(ctx, client.ObjectKey{Name: free}, old)).To(Succeed())

			By("L1 is deposed; L2 leads; " + free + " is deleted and recreated, and b is created")
			depose(ctx, l1, holder)
			uid, err := cellEnv.RecreateHost(ctx, free)
			Expect(err).NotTo(HaveOccurred())
			newInstance(ctx, "b.e1")
			// heldOn is the record of the old incarnation, which holds a's
			// entry as long as the bind can commit.
			heldOn := func(g Gomega) {
				rec := &runtimev1alpha1.HostAllocation{}
				g.Expect(admin.Get(ctx, client.ObjectKey{Name: free}, rec)).To(Succeed())
				g.Expect(rec.Spec.HostUID).To(Equal(old.Spec.HostUID), "the old incarnation's record")
				g.Expect(rec.Spec.Entries).To(ContainElement(HaveField("InstanceUID", a.UID)), "a's entry")
				g.Expect(hostOf(ctx, "b.e1")(g)).To(BeEmpty(), "b is not placed")
			}
			By("L2 retires the old incarnation's record: its void of a is held")
			Eventually(func(g Gomega) {
				if void.holding.Load() == 0 {
					g.Expect(entryOfA(g)).To(BeEmpty(), "the void is sent, or a's entry is gone")
				}
			}).WithTimeout(30 * time.Second).Should(Succeed())
			Consistently(heldOn).WithTimeout(time.Second).Should(Succeed())

			if order == "A" {
				By("A: the void commits; the entry stays while L1's bind can commit")
				voidReleased.Store(true)
				void.release()
				Eventually(func(g Gomega) {
					c := meta.FindStatusCondition(instance(ctx, g, "a.e1").Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
					g.Expect(c).NotTo(BeNil())
					g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonReservationVoided))
				}).WithTimeout(30 * time.Second).Should(Succeed())
				Eventually(func() int64 { return removal.holding.Load() }).WithTimeout(30*time.Second).Should(BeNumerically(">", 0), "the removal is sent")
				Consistently(heldOn).WithTimeout(time.Second).Should(Succeed())

				By("A: L1's bind goes on, and is refused for a's revision")
				pause.Release()
				Eventually(l1Bind.answers).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
				Expect(l1Bind.answers()[0]).To(MatchRegexp(`^\S+ \S+ ((409|403) |`+outOfTime+`)`), "the void moved a past the bind's revision")
				Consistently(hostOf(ctx, "a.e1")).WithTimeout(time.Second).Should(BeEmpty())
				Consistently(heldOn).WithTimeout(time.Second).Should(Succeed())

				By("A: the removal goes on; the entry is gone")
				removal.release()
			} else {
				By("B: L1's bind goes on first and commits, to the old incarnation")
				pause.Release()
				Eventually(l1Bind.answers).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
				Expect(l1Bind.answers()[0]).To(MatchRegexp(`^\S+ \S+ ((200|201) |`+outOfTime+`)`), "the bind commits")
				Eventually(func(g Gomega) *runtimev1alpha1.HostReference { return instance(ctx, g, "a.e1").Spec.HostRef }).
					Should(HaveField("UID", old.Spec.HostUID), "bound to the old incarnation")

				By("B: the void is refused for its precondition; L2 releases a's entry as a bound copy's")
				voidReleased.Store(true)
				void.release()
				Eventually(func() []string { return void.answersTo("/machineinstances/a.e1/status") }).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
				Expect(void.answersTo("/machineinstances/a.e1/status")).To(HaveEach(MatchRegexp(`^\S+ \S+ 409 `)), "conditional on the reserved revision")
				removal.release()
				c := meta.FindStatusCondition(instance(ctx, Default, "a.e1").Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
				Expect(c == nil || c.Reason != runtimev1alpha1.ReasonReservationVoided).To(BeTrue(), "a bound copy is never voided: %v", c)

				By("B: the entry stays while a is held for the old incarnation, which the hostwatch ends")
				Consistently(heldOn).WithTimeout(time.Second).Should(Succeed())
				Expect(applyutil.DropFinalizer(ctx, admin, admin, instance(ctx, Default, "a.e1"), runtimev1alpha1.FinalizerComputelet)).To(Succeed())
			}
			Eventually(func(g Gomega) {
				rec := &runtimev1alpha1.HostAllocation{}
				err := admin.Get(ctx, client.ObjectKey{Name: free}, rec)
				g.Expect(err == nil && rec.Spec.HostUID == old.Spec.HostUID && slices.ContainsFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
					return e.InstanceUID == a.UID
				})).To(BeFalse(), "a's entry of the old incarnation is gone")
			}).WithTimeout(30 * time.Second).Should(Succeed())

			By("b is placed on " + free + " once the old incarnation's record is gone, and the new one is cleared")
			Expect(admin.Delete(ctx, instance(ctx, Default, "a.e1"))).To(Succeed())
			Eventually(func(g Gomega) {
				rec := &runtimev1alpha1.HostAllocation{}
				g.Expect(admin.Get(ctx, client.ObjectKey{Name: free}, rec)).To(Succeed())
				g.Expect(rec.Spec.HostUID).To(Equal(uid))
			}).WithTimeout(time.Minute).Should(Succeed())
			Expect(testenv.ReadyHost(ctx, admin, free)).To(Succeed())
			Eventually(hostOf(ctx, "b.e1")).WithTimeout(time.Minute).Should(Equal(free))
			Expect(instance(ctx, Default, "b.e1").Spec.HostRef.UID).To(Equal(uid))
			mon.expectHeld()
		})
	}

	// §7 #19: L1 reserves a on H and its bind is paused; L2, whose cache
	// shows H full and the filled host G free (stale-cache injection: G's
	// filler is deleted since, and H's record is shown with another entry
	// in the place of a's), reserves a on G and binds it there. L1's bind
	// is then refused, and the per-host reconcile removes a's entry on H
	// (its revision moved, and it is not bound to H). Σ never exceeds
	// capacity on either host.
	it("19", "binds an instance two schedulers reserved on different hosts at most once, and releases the other reservation (§7 #19)", func(ctx SpecContext) {
		mon := monitorAllocations(admin, free, filled)
		l1Bind := &inFlight{match: writeTo("a.e1")}
		l1, holder := lead(ctx, with(short, true, l1Bind.wrap))
		pause := cellEnv.ArmPause("machineinstances/a.e1;holder=" + holder)

		By("L1 reserves a on " + free + " and binds it: the bind is admitted and paused")
		a := newInstance(ctx, "a.e1")
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		Expect(entriesOn(ctx, Default, free)).To(ConsistOf(And(HaveField("InstanceUID", a.UID), HaveField("State", runtimev1alpha1.AllocationReserved))))

		By(filled + "'s filler is deleted, and its entry released: " + filled + " is free")
		filler := &runtimev1alpha1.MachineInstance{}
		Expect(admin.Get(ctx, fillerKey, filler)).To(Succeed())
		Expect(admin.Delete(ctx, filler)).To(Succeed())
		Eventually(admin.Get).WithArguments(ctx, fillerKey, &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(func(g Gomega) {
			rec := &runtimev1alpha1.HostAllocation{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: filled}, rec)).To(Succeed())
			rec.Spec.Entries = slices.DeleteFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return e.InstanceUID == filler.UID })
			g.Expect(admin.Update(ctx, rec)).To(Succeed())
		}).Should(Succeed())
		DeferCleanup(func(ctx context.Context) {
			By("a is deleted, its entry released, and the filler bound to " + filled + " again")
			Expect(client.IgnoreNotFound(admin.Delete(ctx, a))).To(Succeed())
			Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(a), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
			Eventually(func(g Gomega) {
				rec := &runtimev1alpha1.HostAllocation{}
				g.Expect(admin.Get(ctx, client.ObjectKey{Name: filled}, rec)).To(Succeed())
				if kept := slices.DeleteFunc(slices.Clone(rec.Spec.Entries), func(e runtimev1alpha1.AllocationEntry) bool { return e.InstanceUID == a.UID }); len(kept) != len(rec.Spec.Entries) {
					rec.Spec.Entries = kept
					g.Expect(admin.Update(ctx, rec)).To(Succeed())
				}
			}).Should(Succeed())
			refill := failoverInstance(fillerKey.Namespace, fillerKey.Name, cell)
			refill.Spec.HostRef = &runtimev1alpha1.HostReference{Name: filled, UID: "host-uid", Generation: "x"}
			refill.Labels[runtimev1alpha1.LabelHost] = filled
			Expect(testenv.CreateBound(ctx, admin, refill)).To(Succeed())
		})

		By("L2's cache: a unbound, " + free + " full with another instance's entry, " + filled + " free")
		snap := staleClient{}
		Expect(admin.List(ctx, &snap.instances)).To(Succeed())
		Expect(admin.List(ctx, &snap.records)).To(Succeed())
		for i := range snap.records.Items {
			rec := &snap.records.Items[i]
			for j := range rec.Spec.Entries {
				if e := &rec.Spec.Entries[j]; e.InstanceUID == a.UID {
					e.InstanceUID, e.MachineUID = "stale-z", "m-stale-z"
					e.Instance = runtimev1alpha1.AllocationInstance{Namespace: ns, Name: "z"}
				}
			}
		}

		By("L2 leads (L1 is deposed) and reconciles a through the second cell-apiserver")
		fenced, err := client.New(cellEnv.Fenced(ctx, second().SchedulerConfig(), policy.GroupCellScheduler), client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		Eventually(l1.Exited()).WithTimeout(30*time.Second).Should(BeClosed(), "the deposed leader stops")
		snap.Client = fenced
		r := &hostscheduler.Reconciler{Client: indexed(snap), APIReader: fenced, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config: cellconfig.NewReader(admin).Get}
		lease := func() string {
			l := &coordinationv1.Lease{}
			Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: filled}, l)).To(Succeed())
			return l.Spec.RenewTime.String()
		}
		for pass := range 3 {
			if hostOf(ctx, "a.e1")(Default) != "" {
				break
			}
			seen := lease()
			_, err := r.Reconcile(ctx, reconcileRequest(a))
			Expect(err).NotTo(HaveOccurred(), "pass %d", pass)
			Eventually(lease).ShouldNot(Equal(seen), "a renewal of %s's Lease", filled)
		}
		Expect(hostOf(ctx, "a.e1")(Default)).To(Equal(filled), "L2 binds a to "+filled)
		Expect(entriesOn(ctx, Default, free)).To(ContainElement(HaveField("InstanceUID", a.UID)), "L1's reservation of a is still on "+free)

		By("L1's paused bind goes on, and is refused for a's revision")
		pause.Release()
		Eventually(l1Bind.answers).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
		Expect(l1Bind.answers()[0]).To(MatchRegexp(`^\S+ \S+ ((409|403) |`+outOfTime+`)`), "L2's bind moved a past the reserved revision")
		Consistently(hostOf(ctx, "a.e1")).WithTimeout(time.Second).Should(Equal(filled), "bound once, to "+filled)

		By("the per-host reconcile removes a's entry on " + free)
		ar := &hostscheduler.AllocationReconciler{Client: indexed(fenced), APIReader: fenced, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config: cellconfig.NewReader(admin).Get}
		Eventually(func(g Gomega) {
			_, err := ar.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: free}})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(entriesOn(ctx, g, free)).NotTo(ContainElement(HaveField("InstanceUID", a.UID)))
		}).WithTimeout(30 * time.Second).Should(Succeed())
		Expect(entriesOn(ctx, Default, filled)).To(ConsistOf(And(HaveField("InstanceUID", a.UID), HaveField("State", runtimev1alpha1.AllocationBound))))
		mon.expectHeld()
	})
}

// reconcileRequest is the request of inst.
func reconcileRequest(inst *runtimev1alpha1.MachineInstance) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: inst.Namespace, Name: inst.Name}}
}

// indexed is c, which has no cache, for a controller that lists by an index.
func indexed(c client.Client) client.Client { return indextest.Client(c, hostscheduler.Indexes...) }
