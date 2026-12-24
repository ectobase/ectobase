// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellauthority"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// gate holds a process's requests that match, until it is released. A held
// request whose caller gave up meanwhile (its context ended: the process
// lost its lead, or the client's timeout passed) is sent all the same once
// released, as a write already on its way would arrive late; every held
// request's answer is recorded.
type gate struct {
	match    func(*http.Request) bool
	released chan struct{}
	once     sync.Once
	holding  atomic.Int64

	mu      sync.Mutex
	answers []string // "<method> <path> <status or error> <body>"
}

func newGate(match func(*http.Request) bool) *gate {
	return &gate{match: match, released: make(chan struct{})}
}

func (g *gate) release() { g.once.Do(func() { close(g.released) }) }

func (g *gate) record(r *http.Request, resp *http.Response, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	answer := r.Method + " " + r.URL.Path + " "
	if err != nil {
		answer += err.Error()
	} else {
		// The body says why a write was refused; the caller reads it all the same.
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		answer += strconv.Itoa(resp.StatusCode) + " " + string(body)
	}
	g.answers = append(g.answers, answer)
}

// answersTo returns the recorded answers to held requests whose path ends
// with suffix.
func (g *gate) answersTo(suffix string) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []string
	for _, a := range g.answers {
		if fields := strings.Fields(a); len(fields) >= 2 && strings.HasSuffix(fields[1], suffix) {
			out = append(out, a)
		}
	}
	return out
}

func (g *gate) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripper(func(r *http.Request) (*http.Response, error) {
		if !g.match(r) {
			return rt.RoundTrip(r)
		}
		var body []byte
		if r.Body != nil {
			var err error
			if body, err = io.ReadAll(r.Body); err != nil {
				return nil, err
			}
			_ = r.Body.Close()
		}
		// send sends the request as it was, under ctx.
		send := func(ctx context.Context) (*http.Response, error) {
			out := r.Clone(ctx)
			out.Body = io.NopCloser(bytes.NewReader(body))
			resp, err := rt.RoundTrip(out)
			g.record(r, resp, err)
			return resp, err
		}
		g.holding.Add(1)
		select {
		case <-g.released:
			return send(r.Context())
		case <-r.Context().Done():
			go func() {
				<-g.released
				if resp, err := send(context.Background()); err == nil {
					_ = resp.Body.Close()
				}
			}()
			return nil, r.Context().Err()
		}
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// refuse fails, without sending them, a process's requests that match.
func refuse(match func(*http.Request) bool) func(http.RoundTripper) http.RoundTripper {
	return func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if match(r) {
				return nil, errors.New("refused by the test")
			}
			return rt.RoundTrip(r)
		})
	}
}

// writeTo matches a write (PATCH, PUT) to the instance copy name itself,
// not its status: a binding.
func writeTo(name string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return (r.Method == http.MethodPatch || r.Method == http.MethodPut) && strings.HasSuffix(r.URL.Path, "/machineinstances/"+name)
	}
}

// writeToAny matches every write to the instance copy name, its status
// included.
func writeToAny(name string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return r.Method != http.MethodGet && (strings.HasSuffix(r.URL.Path, "/machineinstances/"+name) ||
			strings.HasSuffix(r.URL.Path, "/machineinstances/"+name+"/status"))
	}
}

// writeToStatus matches a write to the status of the instance copy name.
func writeToStatus(name string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return r.Method != http.MethodGet && strings.HasSuffix(r.URL.Path, "/machineinstances/"+name+"/status")
	}
}

// startSplitCell starts the cell split's cell of cell failoverCell (the
// cellfaults build, with opts): the Ready hosts hostNames of one cpu each,
// their Leases renewed every second as computelets would until the
// container ends, their records cleared, and a filler instance bound to
// the second, so the cell has exactly one free slot, on the first. It
// returns the cell and a cell admin's client.
func startSplitCell(ctx context.Context, failoverCell string, hostNames []string, opts ...testenv.CellOption) (*testenv.Cell, client.WithWatch) {
	GinkgoHelper()
	c, cellEnv := testenv.StartCellClient(scheme, append([]testenv.CellOption{testenv.WithFaults()}, opts...)...)
	// No broker runs for it: the cell holds execution authority throughout.
	cellEnv.GrantAuthority(ctx)
	testenv.SetCellConfiguration(ctx, c, cellConfiguration())
	admin, err := client.NewWithWatch(cellEnv.AdminConfig(), client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	By("two Ready hosts of one cpu each, their Leases renewed every second as computelets would")
	for _, name := range hostNames {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		Expect(admin.Create(ctx, h)).To(Succeed())
		ready := metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
			WithReason("Test").WithMessage("test").WithLastTransitionTime(metav1.Now())
		Expect(admin.Status().Apply(ctx, runtimeac.Host(name).WithStatus(runtimeac.HostStatus().WithConditions(ready)),
			client.FieldOwner("test-computelet-ready"), client.ForceOwnership)).To(Succeed())
	}
	rctx, cancel := context.WithCancel(context.Background())
	DeferCleanup(cancel)
	go testenv.LetGoOfDeleted(rctx, admin)
	go func() {
		defer GinkgoRecover()
		for {
			for _, name := range hostNames {
				holder, err := testenv.ReadHostLeaseHolder(rctx, admin, name)
				if err == nil {
					err = admin.Apply(rctx, coordinationv1ac.Lease(name, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
						WithHolderIdentity(holder).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now()))),
						client.FieldOwner("test-computelet"), client.ForceOwnership)
				}
				if rctx.Err() != nil {
					return // the call was cut off with the specs
				}
				Expect(err).NotTo(HaveOccurred(), "renewing the Lease of %s", name)
			}
			select {
			case <-rctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()

	By("their allocation records cleared, as their computelets' inventories would")
	for _, name := range hostNames {
		Expect(testenv.ReadyHost(ctx, admin, name)).To(Succeed())
	}

	By("a filler instance bound to " + hostNames[1] + ": the cell has exactly one free slot, on " + hostNames[0])
	filler := failoverInstance("failover-filler", "filler", failoverCell)
	filler.Spec.HostRef = &runtimev1alpha1.HostReference{Name: hostNames[1], UID: "host-uid", Generation: "x"}
	filler.Labels[runtimev1alpha1.LabelHost] = hostNames[1]
	Expect(testenv.CreateBound(ctx, admin, filler)).To(Succeed())
	return cellEnv, admin
}

var _ = Describe("the cell split", Ordered, func() {
	const failoverCell = "cell-failover"
	hostNames := []string{"failover-1", "failover-2"}
	var (
		cellEnv *testenv.Cell
		admin   client.WithWatch
	)

	BeforeAll(func(ctx SpecContext) {
		cellEnv, admin = startSplitCell(ctx, failoverCell, hostNames)
	})

	// §8: no double binding across a cell scheduler failover, and no late
	// write of a deposed leader (cell allocation and fencing design §7 #1).
	// The leader's bind of a is held on its way while it loses the lead; the
	// follower takes over, its own bind of a held; then the leader's held
	// write arrives, and only its fencing token refuses it.
	It("refuses a deposed scheduler's late bind for its fencing token after a leadership change", func(ctx SpecContext) {
		for round := range 3 {
			By(fmt.Sprintf("failover %d of 3", round+1))
			failover(ctx, admin, cellEnv, failoverCell, hostNames[0])
		}
	})

	// The contended specs (§7 #2, 2b, 3, 4, 5): #2 is B7.4a's pending
	// transport-gate form of this race, a bind admitted while its tenure was
	// current that commits after the follower took over, now paused after
	// admission (the cellfaults pause hook).
	Context("contended", func() {
		contendedSpecs(func() (*testenv.Cell, client.WithWatch) { return cellEnv, admin }, failoverCell, hostNames[0], hostNames[1])
	})

	// presenting is a client of the cell scheduler's identity that presents
	// values in the fencing token header on every request.
	presenting := func(values ...string) client.Client {
		cfg := cellEnv.SchedulerConfig()
		cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				r = r.Clone(r.Context())
				for _, v := range values {
					r.Header.Add(fencingtoken.Header, v)
				}
				return rt.RoundTrip(r)
			})
		})
		c, err := client.New(cfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		return c
	}
	schedulerLease := func(ctx context.Context, g ...Gomega) *coordinationv1.Lease {
		expect := Expect
		if len(g) > 0 {
			expect = g[0].Expect
		}
		l := &coordinationv1.Lease{}
		expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler}, l)).To(Succeed())
		return l
	}
	fillerKey := client.ObjectKey{Namespace: "failover-filler", Name: "filler"}
	// noop writes the filler instance unchanged as c: a merge patch of
	// nothing, which every check but the token's admits.
	noop := func(ctx context.Context, c client.Client) error {
		return c.Patch(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: fillerKey.Namespace, Name: fillerKey.Name}},
			client.RawPatch(types.MergePatchType, []byte(`{}`)))
	}

	// §7 #7: a recreated election Lease is another tenure.
	It("refuses the previous token once the election Lease was deleted and recreated, and stops the process that held it", func(ctx SpecContext) {
		short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond}
		before := electionHolder(ctx, admin)
		first := testenv.RunCellScheduler(cellEnv, scheme, short)
		DeferCleanup(first.Stop)
		Eventually(func() string { return electionHolder(ctx, admin) }).ShouldNot(BeElementOf(before, ""), "the scheduler leads")
		old := schedulerLease(ctx)
		oldToken := fencingtoken.Of(old)
		Expect(noop(ctx, presenting(oldToken.String()))).To(Succeed(), "the current token")

		By("a cell admin deletes the election Lease")
		Expect(admin.Delete(ctx, old)).To(Succeed())
		Eventually(first.Exited()).Should(BeClosed(), "the process whose tenure ended stops")
		Expect(first.Err()).To(MatchError(election.ErrTenureChanged))

		By("a new scheduler leads on a new Lease")
		second := testenv.RunCellScheduler(cellEnv, scheme, short)
		DeferCleanup(second.Stop)
		var cur *coordinationv1.Lease
		Eventually(func(g Gomega) {
			cur = schedulerLease(ctx, g)
			g.Expect(cur.UID).NotTo(Equal(old.UID))
			g.Expect(cur.Spec.HolderIdentity).NotTo(BeNil())
			g.Expect(*cur.Spec.HolderIdentity).NotTo(BeElementOf("", oldToken.Holder))
		}).Should(Succeed())

		err := noop(ctx, presenting(oldToken.String()))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the previous token: %v", err)
		Expect(err.Error()).To(ContainSubstring("stale fencing token: the election Lease was recreated"))
		Expect(noop(ctx, presenting(fencingtoken.Of(cur).String()))).To(Succeed(), "the new holder's token")
		Consistently(second.Exited()).WithTimeout(time.Second).ShouldNot(BeClosed())
	})

	// Design §3.4: the header reaches admission for every write verb the
	// cell scheduler may send (the authorizer refuses its creates and
	// deletes first; the admission's unit specs cover them).
	It("checks the fencing token on an update, a merge and a JSON patch, an apply, and on the status subresource alike", func(ctx SpecContext) {
		cellEnv.Fenced(ctx, cellEnv.SchedulerConfig(), policy.GroupCellScheduler)
		cur := fencingtoken.Of(schedulerLease(ctx))
		stale := fencingtoken.Token{LeaseUID: cur.LeaseUID, Transitions: cur.Transitions, Holder: "deposed_x"}
		apply := []byte(`{"apiVersion":"runtime.ectobase.dev/v1alpha1","kind":"MachineInstance","metadata":{"namespace":"` +
			fillerKey.Namespace + `","name":"` + fillerKey.Name + `"}}`)
		filler := func() *runtimev1alpha1.MachineInstance {
			return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: fillerKey.Namespace, Name: fillerKey.Name}}
		}
		for _, w := range []struct {
			verb  string
			write func(context.Context, client.Client) error
		}{
			{"update", func(ctx context.Context, c client.Client) error {
				inst := &runtimev1alpha1.MachineInstance{}
				Expect(admin.Get(ctx, fillerKey, inst)).To(Succeed())
				return c.Update(ctx, inst)
			}},
			{"merge patch", noop},
			{"JSON patch", func(ctx context.Context, c client.Client) error {
				return c.Patch(ctx, filler(), client.RawPatch(types.JSONPatchType, []byte(`[{"op":"test","path":"/metadata/name","value":"filler"}]`)))
			}},
			{"apply", func(ctx context.Context, c client.Client) error {
				return c.Patch(ctx, filler(), client.RawPatch(types.ApplyPatchType, apply), client.FieldOwner("test-fencing"))
			}},
			{"status update", func(ctx context.Context, c client.Client) error {
				inst := &runtimev1alpha1.MachineInstance{}
				Expect(admin.Get(ctx, fillerKey, inst)).To(Succeed())
				return c.Status().Update(ctx, inst)
			}},
			{"status merge patch", func(ctx context.Context, c client.Client) error {
				return c.Status().Patch(ctx, filler(), client.RawPatch(types.MergePatchType, []byte(`{}`)))
			}},
			{"status apply", func(ctx context.Context, c client.Client) error {
				return c.Status().Patch(ctx, filler(), client.RawPatch(types.ApplyPatchType, apply), client.FieldOwner("test-fencing"))
			}},
		} {
			By(w.verb)
			for _, tc := range []struct {
				name   string
				c      client.Client
				reason string
			}{
				{"no token", presenting(), "missing fencing token"},
				{"a stale token", presenting(stale.String()), "stale fencing token"},
				{"a malformed token", presenting("v1;" + string(cur.LeaseUID)), "malformed fencing token"},
				{"two tokens", presenting(cur.String(), cur.String()), "malformed fencing token"},
			} {
				err := w.write(ctx, tc.c)
				Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s, %s: %v", w.verb, tc.name, err)
				Expect(err.Error()).To(ContainSubstring(tc.reason), "%s, %s", w.verb, tc.name)
			}
			Expect(w.write(ctx, presenting(cur.String()))).To(Succeed(), "%s with the current token", w.verb)
		}

		By("a cell admin's write needs none, and a token it presents is ignored")
		Expect(noop(ctx, admin)).To(Succeed())
		adminCfg := cellEnv.AdminConfig()
		adminCfg.Wrap(fencingtoken.Transport(func() (fencingtoken.Token, error) { return stale, nil }, nil))
		staleAdmin, err := client.New(adminCfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		Expect(noop(ctx, staleAdmin)).To(Succeed())
	})

	// Design §3.1 rests on it: a Lease created anew gets a UID of the
	// server's, so a recreated election Lease never takes the UID of a
	// previous tenure, whatever its creator sends.
	It("assigns every object's UID itself, ignoring one the client sent", func(ctx SpecContext) {
		chosen := types.UID("8f0e6a4e-0000-4000-8000-000000000001")
		l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace,
			Name: "uid-check", UID: chosen}}
		Expect(admin.Create(ctx, l)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(admin.Delete(ctx, l)).To(Succeed()) })
		inst := failoverInstance("uid-check", "uid-check", "cell-elsewhere")
		inst.UID = chosen
		Expect(admin.Create(ctx, inst)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(admin.Delete(ctx, inst)).To(Succeed()) })
		// A Host's UID names its incarnation (cell allocation and fencing
		// design §4.14, §10 A1): a recreated Host never takes a chosen one.
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "uid-check", UID: chosen},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(admin.Create(ctx, h)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(admin.Delete(ctx, h)).To(Succeed()) })
		for _, obj := range []client.Object{&coordinationv1.Lease{}, &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.Host{}} {
			key := client.ObjectKeyFromObject(l)
			switch obj.(type) {
			case *runtimev1alpha1.MachineInstance:
				key = client.ObjectKeyFromObject(inst)
			case *runtimev1alpha1.Host:
				key = client.ObjectKeyFromObject(h)
			}
			Expect(admin.Get(ctx, key, obj)).To(Succeed())
			Expect(obj.GetUID()).NotTo(Or(BeEmpty(), Equal(chosen)), "%T", obj)
		}
	})
})

// failoverInstance is an unbound instance copy name of one cpu in ns, on
// cell.
func failoverInstance(ns, name, cell string) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{runtimev1alpha1.LabelCell: cell,
			// A copy is reserved by its Machine (sibling exclusion).
			runtimev1alpha1.LabelMachineUID: "m-" + ns + "-" + name}},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + ns + "-" + name)},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Power:      runtimev1alpha1.PowerOn,
			Class: runtimev1alpha1.InstanceClass{Name: "one", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
			CellRef: &runtimev1alpha1.CellObjectReference{Name: cell, UID: testenv.CellUID},
		},
	}
}

// electionHolder returns the holder of the cell scheduler's election Lease,
// "" if there is none.
func electionHolder(ctx context.Context, c client.Client) string {
	l := &coordinationv1.Lease{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler}, l); err != nil || l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}

// failover runs one contended failover on cellEnv, whose cell has exactly
// one free slot, on host free. A leading cell scheduler's bind of instance
// a is held on its way (a gate in its transport); then its election Lease
// requests are held too, so it loses the lead after its renew deadline and
// exits; the follower takes over, its own bind of a to free held in turn.
// Then the gate opens and the deposed leader's held bind arrives: it must
// be refused by its fencing token (nothing else could, a being unwritten;
// then the follower's bind goes on), every instance bound at most once and
// never rebound, and free hold at most one instance.
func failover(ctx context.Context, admin client.WithWatch, cellEnv *testenv.Cell, cell, free string) {
	ns := names.SimpleNameGenerator.GenerateName("failover-")
	var cleanups []func()
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}()
	newInstance := func(name string) {
		inst := failoverInstance(ns, name, cell)
		Expect(admin.Create(ctx, inst)).To(Succeed())
		cleanups = append(cleanups, func() {
			Expect(client.IgnoreNotFound(admin.Delete(context.Background(), inst))).To(Succeed())
			Eventually(admin.Get).WithArguments(context.Background(), client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}).
				Should(Satisfy(apierrors.IsNotFound))
		})
	}

	By("recording every spec.hostRef each instance copy shows")
	var mu sync.Mutex
	transitions := map[string][]string{}
	var watchEnded atomic.Bool
	w, err := admin.Watch(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(ns))
	Expect(err).NotTo(HaveOccurred())
	cleanups = append(cleanups, w.Stop)
	go func() {
		defer watchEnded.Store(true)
		for ev := range w.ResultChan() {
			inst, ok := ev.Object.(*runtimev1alpha1.MachineInstance)
			if !ok {
				continue
			}
			host := ""
			if inst.Spec.HostRef != nil {
				host = inst.Spec.HostRef.Name
			}
			mu.Lock()
			seen := transitions[inst.Name]
			if len(seen) == 0 || seen[len(seen)-1] != host {
				transitions[inst.Name] = append(seen, host)
			}
			mu.Unlock()
		}
	}()
	hostOf := func(name string) func(g Gomega) string {
		return func(g Gomega) string {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, inst)).To(Succeed())
			if inst.Spec.HostRef == nil {
				return ""
			}
			return inst.Spec.HostRef.Name
		}
	}

	By("a leading cell scheduler whose binds of a are held on their way, and a follower")
	var leaseHeld atomic.Bool
	leaderGate := newGate(func(r *http.Request) bool {
		return writeTo("a")(r) || (leaseHeld.Load() && strings.Contains(r.URL.Path, "/leases/"+policy.LeaseScheduler))
	})
	cleanups = append(cleanups, leaderGate.release)
	short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond}
	leaderOpts, followerOpts := short, short
	// Only the leader has to lose its lead fast: how long the follower waits for it is
	// in the Lease. On a busy machine one slow answer would cost the follower its own.
	followerOpts.LeaseDuration, followerOpts.RenewDeadline = 15*time.Second, election.RenewDeadline
	leaderOpts.KeepLeadOnStop = true
	leaderOpts.Config = cellEnv.SchedulerConfig()
	leaderOpts.Config.Wrap(leaderGate.wrap)
	// The follower's writes of a are held too, until the deposed leader's bind was
	// answered: its bind, and the NoFit it may write first, while it does not know the
	// host yet. a is then still unwritten, its resourceVersion matches, the Host is
	// there, and only the fencing token can refuse the late bind.
	followerGate := newGate(writeToAny("a"))
	cleanups = append(cleanups, followerGate.release)
	followerOpts.Config = cellEnv.SchedulerConfig()
	followerOpts.Config.Wrap(followerGate.wrap)
	before := electionHolder(ctx, admin)
	leader := testenv.RunCellScheduler(cellEnv, scheme, leaderOpts)
	cleanups = append(cleanups, leader.Stop)
	var leaderHolder string
	Eventually(func() string {
		leaderHolder = electionHolder(ctx, admin)
		return leaderHolder
	}).ShouldNot(BeElementOf(before, ""), "the first one leads")
	follower := testenv.RunCellScheduler(cellEnv, scheme, followerOpts)
	cleanups = append(cleanups, follower.Stop)

	By("the leader binds a to " + free + ": its write is held")
	newInstance("a")
	Eventually(leaderGate.holding.Load).Should(BeNumerically(">=", 1))

	By("the leader's election Lease requests are held: it loses the lead, the follower takes over")
	leaseHeld.Store(true)
	Eventually(func() string { return electionHolder(ctx, admin) }).ShouldNot(BeElementOf(leaderHolder, ""), "the follower leads")
	Eventually(leader.Exited()).Should(BeClosed(), "the deposed leader exits")
	Eventually(followerGate.holding.Load).WithTimeout(30*time.Second).Should(BeNumerically(">=", 1), "the follower takes a up: its write is held")

	By("the gate opens: the deposed leader's held bind of a arrives")
	leaderGate.release()
	Eventually(func() []string { return leaderGate.answersTo("/machineinstances/a") }).ShouldNot(BeEmpty())
	for _, answer := range leaderGate.answersTo("/machineinstances/a") {
		Expect(answer).To(MatchRegexp(`^\S+ \S+ 403 .*stale fencing token: the election Lease is held by`),
			"the deposed leader's late bind is refused for its fencing token")
	}
	By("the follower's held write of a goes on")
	followerGate.release()
	Eventually(hostOf("a")).WithTimeout(30*time.Second).Should(Equal(free), "the follower binds a to the free slot")

	Consistently(func(g Gomega) {
		on := &runtimev1alpha1.MachineInstanceList{}
		g.Expect(admin.List(ctx, on)).To(Succeed())
		n := 0
		for _, inst := range on.Items {
			if inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == free {
				n++
			}
		}
		g.Expect(n).To(BeNumerically("<=", 1), "%s holds at most one instance", free)
		mu.Lock()
		defer mu.Unlock()
		for name, seen := range transitions {
			g.Expect(len(seen)).To(BeNumerically("<=", 2), "%s: bound at most once, never rebound: %v", name, seen)
			g.Expect(seen[0]).To(BeEmpty(), "%s: delivered unbound", name)
		}
	}).WithTimeout(3 * time.Second).Should(Succeed())
	Expect(watchEnded.Load()).To(BeFalse(), "the watch saw every transition until the end")
}

// cellCondition is the golden cell's condition t.
func cellCondition(g Gomega, t string) *metav1.Condition {
	c := meta.FindStatusCondition(goldenCell(g).Status.Conditions, t)
	g.Expect(c).NotTo(BeNil(), "%s", t)
	return c
}

var _ = Describe("the golden cell's processes", Ordered, func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "cellsplit-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// guestRunsOn holds that m runs on as it did: Running at epoch 1, its
	// machine on the host it was placed on.
	guestRunsOn := func(m *computev1alpha1.Machine) {
		got := waitRunning(m, 1)
		h := hostNamed(hosts, got.Status.Host)
		Expect(h).NotTo(BeNil())
		Consistently(func(g Gomega) {
			cur := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), cur)).To(Succeed())
			g.Expect(cur.Status.Epoch).To(Equal(int64(1)))
			g.Expect(cur.Status.Host).To(Equal(got.Status.Host))
			g.Expect(machineOn(g, h, m)).To(BeTrue(), "the guest runs on its host")
		}).WithTimeout(5 * time.Second).WithPolling(500 * time.Millisecond).Should(Succeed())
	}
	unschedulable := func(name string) {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: name + ".e1"}, inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonUnschedulable))
			g.Expect(c.Message).To(ContainSubstring("1 take no placement"))
			g.Expect(inst.Spec.CellRef).To(BeNil())
		}).Should(Succeed())
	}
	// stopWithin is how soon a stopped process's condition turns False: its
	// election Lease is handed back at once (or expires within its 15 s),
	// the broker looks every second and reports within its health interval.
	const stopWithin = 15*time.Second + healthInterval + 10*time.Second
	goldenSel := &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenName}}
	// processesReported waits for a health report written after it was
	// called that shows both cell processes operational. A report found at
	// once may be the last one of a broker an earlier spec restarted: the
	// new broker's first reports call both processes Unknown
	// (InsufficientObservation) until it has seen their Leases renewed
	// (liveness.Observer.Renewed), so a condition read then is no effect of
	// what a spec stops.
	processesReported := func() {
		GinkgoHelper()
		since := time.Now()
		Eventually(func(g Gomega) {
			cc := goldenCell(g)
			g.Expect(cc.Status.Health).NotTo(BeNil())
			g.Expect(cc.Status.Health.ReportedAt.Time.After(since)).To(BeTrue(), "a report written after %v", since)
			for _, t := range []string{computev1alpha1.ConditionSchedulingReady, computev1alpha1.ConditionRecoveryControllerReady} {
				g.Expect(meta.IsStatusConditionTrue(cc.Status.Conditions, t)).To(BeTrue(), "%s: %v", t, meta.FindStatusCondition(cc.Status.Conditions, t))
			}
		}).WithTimeout(stopWithin).Should(Succeed())
	}

	It("turns SchedulingReady False while the cell scheduler is down, and guests run on (§8)", func() {
		expectPlaceable()
		m := createMachine(ns.Name, "steady", "small", goldenSel)
		DeferCleanup(func() { releaseMachine(m, 1, golden, hosts) })
		waitRunning(m, 1)

		processesReported()
		By("stopping the cell scheduler")
		goldenScheduler.Stop()
		restarted := false
		DeferCleanup(func() {
			if !restarted {
				startGoldenScheduler()
			}
		})
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionSchedulingReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSchedulerUnavailable))
		}).WithTimeout(stopWithin).Should(Succeed())
		rc := meta.FindStatusCondition(goldenCell(Default).Status.Conditions, computev1alpha1.ConditionRecoveryControllerReady)
		Expect(rc).To(HaveField("Status", metav1.ConditionTrue), "the controller manager runs on: %+v", rc)
		guestRunsOn(m)

		By("a new Machine: the cell takes no placement")
		late := createMachine(ns.Name, "late", "small", goldenSel)
		DeferCleanup(func() { releaseMachine(late, 1, golden, hosts) })
		unschedulable("late")

		By("starting the cell scheduler again")
		startGoldenScheduler()
		restarted = true
		expectPlaceable()
		waitRunning(late, 1)
		guestRunsOn(m)
	})

	It("turns RecoveryControllerReady False while the cell controller manager is down, and guests run on (§8)", func() {
		expectPlaceable()
		m := createMachine(ns.Name, "watched", "small", goldenSel)
		DeferCleanup(func() { releaseMachine(m, 1, golden, hosts) })
		waitRunning(m, 1)

		processesReported()
		By("stopping the cell controller manager")
		goldenControllerManager.Stop()
		restarted := false
		DeferCleanup(func() {
			if !restarted {
				startGoldenControllerManager()
			}
		})
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionRecoveryControllerReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonControllerManagerUnavailable))
		}).WithTimeout(stopWithin).Should(Succeed())
		Expect(meta.IsStatusConditionTrue(goldenCell(Default).Status.Conditions, computev1alpha1.ConditionSchedulingReady)).To(BeTrue(),
			"the scheduler runs on: the cell still takes placement")
		guestRunsOn(m)

		By("starting the cell controller manager again")
		startGoldenControllerManager()
		restarted = true
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionRecoveryControllerReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReady))
		}).WithTimeout(stopWithin).Should(Succeed())
		guestRunsOn(m)
	})

	It("keeps a drained host free and its migration request while central is down (§8)", func() {
		expectPlaceable()
		m := createMachine(ns.Name, "drained", "small", goldenSel)
		running := waitRunning(m, 1)
		drained := hostNamed(hosts, running.Status.Host)
		Expect(drained).NotTo(BeNil())
		copyKey := client.ObjectKey{Namespace: ns.Name, Name: "drained.e1"}
		setDrain := func(on bool) {
			Eventually(func(g Gomega) {
				h := &runtimev1alpha1.Host{}
				g.Expect(golden.Get(ctx, client.ObjectKey{Name: drained.name}, h)).To(Succeed())
				h.Spec.Drain = on
				g.Expect(golden.Update(ctx, h)).To(Succeed())
			}).Should(Succeed())
		}
		migrationRequested := func(g Gomega, c client.Client) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(c.Get(ctx, copyKey, inst)).To(Succeed())
			cond := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(cond.Reason).To(Equal(runtimev1alpha1.ReasonDrain))
		}

		By("taking central's ectobase API down")
		restore := breakAPIServices(ctx, runtimev1alpha1.SchemeGroupVersion.Group, computev1alpha1.SchemeGroupVersion.Group)
		restored := false
		DeferCleanup(func() {
			if !restored {
				restore()
				stopGoldenBroker()
				startGoldenBroker()
			}
		})
		Eventually(func() error {
			return central.Get(ctx, client.ObjectKey{Name: goldenName}, &computev1alpha1.ComputeCell{})
		}).Should(Satisfy(apierrors.IsServiceUnavailable))

		By("a cell admin drains " + drained.name + ": the cell controller manager asks to migrate its instance, and the request stays")
		setDrain(true)
		DeferCleanup(func() { setDrain(false) })
		Eventually(func(g Gomega) { migrationRequested(g, golden) }).Should(Succeed())
		Consistently(func(g Gomega) { migrationRequested(g, golden) }).WithTimeout(5 * time.Second).WithPolling(500 * time.Millisecond).Should(Succeed())

		By("an instance copy waiting in the cell is bound nowhere: without central synchronization the cell's execution authority ran out (M2)")
		// The broker renews the authority until its last synchronization is too
		// old, and what it granted last runs on: only then is the copy created.
		gate := cellauthority.Gate{Reader: golden, MaxClockSkew: cellConfiguration().MaxClockSkew.Duration}
		Eventually(func(g Gomega) {
			why, err := gate.Check(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(why).NotTo(BeEmpty(), "the cell still holds execution authority")
		}).WithTimeout(6 * cellLease).Should(Succeed())
		id := &runtimev1alpha1.CellIdentity{}
		Expect(golden.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())
		fresh := failoverInstance(ns.Name, "fresh.e1", goldenName)
		fresh.Spec.CellRef.UID = id.Spec.ComputeCellRef.UID
		Expect(golden.Create(ctx, fresh)).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, client.ObjectKeyFromObject(fresh), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonAuthorityUnavailable))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, client.ObjectKeyFromObject(fresh), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).To(BeNil())
		}).WithTimeout(5 * time.Second).WithPolling(200 * time.Millisecond).Should(Succeed())
		Expect(golden.Delete(ctx, fresh)).To(Succeed())
		Eventually(golden.Get).WithArguments(ctx, client.ObjectKeyFromObject(fresh), &runtimev1alpha1.MachineInstance{}).
			Should(Satisfy(apierrors.IsNotFound))

		By("central comes back: the migration request is reflected, and the guest leaves the drained host")
		restore()
		restored = true
		stopGoldenBroker()
		startGoldenBroker()
		expectPlaceable()
		Eventually(func(g Gomega) { migrationRequested(g, central) }).Should(Succeed())
		moved := waitRunning(m, 2)
		Expect(moved.Status.Host).NotTo(Equal(drained.name))
		releaseMachine(m, 2, golden, hosts)
	})
})

// §7 #8: the contended specs #2, #4, #18 and #19 on a cell of two
// cell-apiservers on one etcd: L1 writes through the first, with the pause
// hook on its bind or reservation, and L2 through the second; #4's two
// reservations go one through each. #13 runs across the replicas in
// test/cell (capacity, demand and consistency).
var _ = Describe("the cell split on two cell-apiservers", Ordered, func() {
	var (
		cellEnv *testenv.Cell
		admin   client.WithWatch
	)
	BeforeAll(func(ctx SpecContext) {
		cellEnv, admin = startSplitCell(ctx, "cell-replicas", []string{"replicas-1", "replicas-2"}, testenv.WithAPIServerReplicas(2))
		Expect(cellEnv.Replicas()).To(HaveLen(2))
	})
	contendedSpecs(func() (*testenv.Cell, client.WithWatch) { return cellEnv, admin }, "cell-replicas", "replicas-1", "replicas-2", "2", "4", "18", "19")
})
