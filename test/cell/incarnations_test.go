// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// captured is a write a process sent, as it sent it.
type captured struct {
	method, path, contentType, token string
	body                             []byte
}

// writeRecorder records a process's writes to paths that contain its
// fragment ("/machineinstances/", "/hostallocations/").
type writeRecorder struct {
	fragment string
	mu       sync.Mutex
	got      []captured
}

func (w *writeRecorder) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet && strings.Contains(r.URL.Path, w.fragment) && r.GetBody != nil {
			if b, err := r.GetBody(); err == nil {
				body, _ := io.ReadAll(b)
				_ = b.Close()
				w.mu.Lock()
				w.got = append(w.got, captured{method: r.Method, path: r.URL.RequestURI(), contentType: r.Header.Get("Content-Type"),
					token: r.Header.Get(fencingtoken.Header), body: body})
				w.mu.Unlock()
			}
		}
		return rt.RoundTrip(r)
	})
}

// count is how many writes w recorded.
func (w *writeRecorder) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.got)
}

// at is the n-th write recorded (from 0), if there is one.
func (w *writeRecorder) at(n int) (captured, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n >= len(w.got) {
		return captured{}, false
	}
	return w.got[n], true
}

// releaseOf is the last write recorded of copy name that drops the
// computelet's finalizer.
func (w *writeRecorder) releaseOf(name string) (captured, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := len(w.got) - 1; i >= 0; i-- {
		c := w.got[i]
		if strings.HasSuffix(strings.SplitN(c.path, "?", 2)[0], "/machineinstances/"+name) && bytes.Contains(c.body, []byte("finalizers")) {
			return c, true
		}
	}
	return captured{}, false
}

// detached sends a process's writes detached from their caller: a write
// already on its way is not withdrawn when its caller gives up (its
// process stopped), as a request in flight reaches the server all the
// same.
func detached(rt http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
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

// recordWatch records every version of the allocation records it sees,
// from its start until the spec ends.
type recordWatch struct {
	mu   sync.Mutex
	seen []runtimev1alpha1.HostAllocation
}

func watchRecords(ctx context.Context, c client.WithWatch) *recordWatch {
	GinkgoHelper()
	rw := &recordWatch{}
	w, err := c.Watch(ctx, &runtimev1alpha1.HostAllocationList{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(w.Stop)
	go func() {
		for ev := range w.ResultChan() {
			if rec, ok := ev.Object.(*runtimev1alpha1.HostAllocation); ok && ev.Type != watch.Deleted {
				rw.mu.Lock()
				rw.seen = append(rw.seen, *rec.DeepCopy())
				rw.mu.Unlock()
			}
		}
	}()
	return rw
}

// of is every version seen of the record of incarnation uid, in order.
func (rw *recordWatch) of(uid types.UID) []runtimev1alpha1.HostAllocation {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	var out []runtimev1alpha1.HostAllocation
	for _, rec := range rw.seen {
		if rec.Spec.HostUID == uid {
			out = append(out, rec)
		}
	}
	return out
}

// Host incarnations (cell allocation and fencing design §7 #11, 12a,
// 12b, 12r, 12d and 40; B7.4c.4), on a cell of their own: one host, H,
// run by a computelet on a fake runtime, the cell scheduler and the cell
// controller manager, a 5 s lost-host quarantine. A Host deleted while
// its computelet runs is recreated by its next heartbeat (a new UID), and
// a new session serves it.
var _ = Describe("host incarnations", Ordered, func() {
	const (
		host = "inc-h"
		ns   = "inc"
	)
	// A busy disk has kept etcd from answering for over a second: a process that
	// loses its lease ends, and nothing here starts it again.
	short := testenv.CellProcessOptions{LeaseDuration: 6 * time.Second, RenewDeadline: 5 * time.Second, RetryPeriod: 200 * time.Millisecond}
	var (
		cc       *testenv.Cell
		admin    client.WithWatch
		rt       *fake.MachineRuntime
		comp     *testenv.Computelet
		sched    *testenv.Process
		cm       *testenv.Process
		cmLog    *writeRecorder
		schedLog *writeRecorder
		hostIP   = net.ParseIP("10.251.0.1")
	)
	cellConfig := func() runtimev1alpha1.CellConfigurationSpec {
		spec := testenv.DefaultCellConfiguration()
		spec.HostGracePeriod.Duration = 2 * time.Second
		spec.LostHostQuarantine.Duration = 5 * time.Second
		spec.MaxClockSkew.Duration = 500 * time.Millisecond
		return spec
	}
	runScheduler := func() {
		o := short
		o.Config = cc.SchedulerConfig()
		o.Config.Wrap(schedLog.wrap)
		o.Config.Wrap(detached)
		sched = testenv.RunCellScheduler(cc, testenv.CellScheme(), o)
	}
	runControllerManager := func() {
		o := short
		o.Config = cc.ControllerManagerConfig()
		o.Config.Wrap(cmLog.wrap)
		cm = testenv.RunCellControllerManager(cc, testenv.CellScheme(), o)
	}
	runComputelet := func() {
		comp = testenv.RunComputelet(computelet.Options{
			HostName:         host,
			Resources:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("4Gi")},
			Config:           cc.HostConfig(host, hostIP),
			StorageAddresses: []string{hostIP.String()},
			MachineRuntime:   fake.Serve(GinkgoT(), rt.Register),
			ResyncInterval:   time.Second,
			LeaseDuration:    8 * time.Second,
		}, nil)
	}
	BeforeAll(func(ctx SpecContext) {
		cc = testenv.StartCell(testenv.WithFaults())
		cc.GrantAuthority(context.Background()) // no broker: the cell holds execution authority
		var err error
		admin, err = client.NewWithWatch(cc.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		testenv.SetCellConfiguration(ctx, admin, cellConfig())
		cmLog, schedLog = &writeRecorder{fragment: "/machineinstances/"}, &writeRecorder{fragment: "/hostallocations/"}
		rt = fake.NewMachineRuntime()
		runScheduler()
		runControllerManager()
		runComputelet()
		DeferCleanup(func() {
			comp.Stop()
			sched.Stop()
			cm.Stop()
		})
	})

	hostUID := func(ctx context.Context, g Gomega) types.UID {
		h := &runtimev1alpha1.Host{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
		return h.UID
	}
	record := func(ctx context.Context, g Gomega) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return rec
	}
	// placeable waits until H's record is its current incarnation's and
	// cleared.
	placeable := func(ctx context.Context) types.UID {
		GinkgoHelper()
		var uid types.UID
		Eventually(func(g Gomega) {
			uid = hostUID(ctx, g)
			rec := record(ctx, g)
			g.Expect(rec.Spec.HostUID).To(Equal(uid))
			g.Expect(rec.Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		return uid
	}
	newCopy := func(ctx context.Context, name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{
				runtimev1alpha1.LabelCell: "cell-a", runtimev1alpha1.LabelMachineUID: "m-" + name, runtimev1alpha1.LabelCentralUID: "c-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "one", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-uid"},
			},
		}
		Expect(admin.Create(ctx, inst)).To(Succeed())
		return inst
	}
	get := func(ctx context.Context, g Gomega, name string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, inst)).To(Succeed())
		return inst
	}
	boundTo := func(ctx context.Context, name string) func(g Gomega) types.UID {
		return func(g Gomega) types.UID {
			if ref := get(ctx, g, name).Spec.HostRef; ref != nil {
				return ref.UID
			}
			return ""
		}
	}
	// running waits until name runs on H: bound, and created by the
	// computelet.
	running := func(ctx context.Context, name string) {
		GinkgoHelper()
		Eventually(boundTo(ctx, name)).WithTimeout(time.Minute).ShouldNot(BeEmpty())
		Eventually(comp.Called).WithArguments("CreateMachine c-" + name).WithTimeout(time.Minute).Should(BeTrue())
	}
	// recreate deletes H as a cell admin; its computelet's next heartbeat
	// registers it again. It returns the old and the new UID.
	recreate := func(ctx context.Context) (types.UID, types.UID) {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
		old := h.UID
		Expect(admin.Delete(ctx, h, client.Preconditions{UID: &old})).To(Succeed())
		var cur types.UID
		Eventually(func(g Gomega) {
			cur = hostUID(ctx, g)
			g.Expect(cur).NotTo(Equal(old))
		}).WithTimeout(time.Minute).Should(Succeed())
		return old, cur
	}
	// removeMachine deletes machine c-<name> from H's runtime, as an
	// operator removes a machine the new incarnation keeps as foreign.
	removeMachine := func(ctx context.Context, name string) {
		GinkgoHelper()
		resp, err := rt.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
		Expect(err).NotTo(HaveOccurred())
		for _, m := range resp.GetMachines() {
			if m.GetRef().GetId() == "c-"+name {
				_, err := rt.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: m.GetRef()})
				Expect(err).NotTo(HaveOccurred())
			}
		}
	}
	// remove deletes each copy and waits until it is gone (its hold
	// released by its computelet, or for an old incarnation's by the
	// controller manager), removes what machine of it is left, and waits
	// until H is placeable again.
	remove := func(ctx context.Context, names ...string) {
		GinkgoHelper()
		for _, name := range names {
			inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
			Expect(client.IgnoreNotFound(admin.Delete(ctx, inst))).To(Succeed())
			Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), inst).WithTimeout(time.Minute).Should(Satisfy(apierrors.IsNotFound))
			removeMachine(ctx, name)
		}
		placeable(ctx)
	}
	electionHolder := func(ctx context.Context, lease string) string {
		GinkgoHelper()
		l := &coordinationv1.Lease{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: lease}, l)).To(Succeed())
		Expect(l.Spec.HolderIdentity).NotTo(BeNil())
		return *l.Spec.HolderIdentity
	}
	// reserve adds inst's Reserved entry to H's record as it is, as a cell
	// admin (every writer is held to the same rows).
	reserve := func(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
		cur := &runtimev1alpha1.MachineInstance{}
		if err := admin.Get(ctx, client.ObjectKeyFromObject(inst), cur); err != nil {
			return err
		}
		rec := &runtimev1alpha1.HostAllocation{}
		if err := admin.Get(ctx, client.ObjectKey{Name: host}, rec); err != nil {
			return err
		}
		rec.Spec.Entries = append(rec.Spec.Entries, runtimev1alpha1.AllocationEntry{
			InstanceUID: cur.UID, Epoch: cur.Spec.Epoch, Instance: runtimev1alpha1.AllocationInstance{Namespace: ns, Name: cur.Name},
			MachineUID: cur.Spec.MachineRef.UID, Resources: cur.Spec.Class.Resources, State: runtimev1alpha1.AllocationReserved,
			InstanceResourceVersion: cur.ResourceVersion, ReservedAt: new(metav1.Now())})
		return admin.Update(ctx, rec)
	}
	// bind binds inst to {H, uid} as a cell admin, by a merge patch at its
	// revision.
	bind := func(ctx context.Context, inst *runtimev1alpha1.MachineInstance, uid types.UID) error {
		cur := &runtimev1alpha1.MachineInstance{}
		if err := admin.Get(ctx, client.ObjectKeyFromObject(inst), cur); err != nil {
			return err
		}
		patch := client.MergeFromWithOptions(cur.DeepCopy(), client.MergeFromWithOptimisticLock{})
		cur.Spec.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: uid, Generation: testenv.GenerationOf(uid)}
		cur.Labels[runtimev1alpha1.LabelHost] = host
		return admin.Patch(ctx, cur, patch)
	}
	// serving waits until the new session reports an inventory of
	// incarnation cur, and returns how many calls the computelet made by
	// then: every later one is the new session's.
	serving := func(ctx context.Context, cur types.UID) int {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Status.Inventory).NotTo(BeNil())
			g.Expect(h.Status.Inventory.HostUID).To(Equal(cur))
		}).WithTimeout(time.Minute).Should(Succeed())
		return len(comp.Calls())
	}
	// gatedCalls are the gated runtime calls the computelet made of
	// machine name after the n-th call.
	gatedCalls := func(n int, name string) []string {
		var out []string
		for _, c := range comp.Calls()[n:] {
			if (strings.HasPrefix(c, "CreateMachine ") || strings.HasPrefix(c, "UpdatePower ")) && strings.HasSuffix(c, " c-"+name) {
				out = append(out, c)
			}
		}
		return out
	}

	// §7 #11: the retired record keeps the name; nothing of the old
	// incarnation authorizes anything of the new one.
	It("refuses the old incarnation's reservation, bind and gate, and places nothing on the name until the retired record is gone (§7 #11)", func(ctx SpecContext) {
		placeable(ctx)
		newCopy(ctx, "a11")
		running(ctx, "a11")
		records := watchRecords(ctx, admin)

		By("b reserved on H and not bound: the scheduler is stopped first")
		sched.Stop()
		b := newCopy(ctx, "b11")
		Expect(reserve(ctx, b)).To(Succeed())

		By("H deleted and registered again")
		old, cur := recreate(ctx)
		Expect(record(ctx, Default).Spec.HostUID).To(Equal(old), "the retired record keeps the name")

		By("a reservation into the retired record is refused")
		x := newCopy(ctx, "x11")
		err := reserve(ctx, x)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		By("a bind with the old UID is refused, though the retired record holds b's reservation at b's revision")
		err = bind(ctx, b, old)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("current incarnation"))
		By("a bind with the new UID is refused: no record of the new incarnation")
		err = bind(ctx, b, cur)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)

		By("the new session gates nothing of the old incarnation's: a's machine is foreign to it")
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Status.Inventory).NotTo(BeNil())
			g.Expect(h.Status.Inventory.HostUID).To(Equal(cur))
			g.Expect(h.Status.Inventory.ForeignMachines).To(ContainElement(And(HaveField("ID", "c-a11"), HaveField("Reason", "OtherIncarnation"))))
		}).WithTimeout(time.Minute).Should(Succeed())
		n := len(comp.Calls())
		Consistently(func() []string { return gatedCalls(n, "a11") }).WithTimeout(3*time.Second).Should(BeEmpty(), "the new session's gate refuses a, resync after resync")

		By("the operator removes b, and a's machine; the scheduler runs again")
		Expect(admin.Delete(ctx, b)).To(Succeed())
		removeMachine(ctx, "a11")
		runScheduler()

		By("x is placed only once the retired record is gone, on the new incarnation")
		Eventually(func(g Gomega) {
			rec := record(ctx, g)
			if rec.Spec.HostUID == old {
				g.Expect(get(ctx, g, "x11").Spec.HostRef).To(BeNil(), "nothing is placed on the name while the retired record holds it")
			}
			g.Expect(boundTo(ctx, "x11")(g)).To(Equal(cur))
		}).WithTimeout(2 * time.Minute).Should(Succeed())
		newRecords := records.of(cur)
		Expect(newRecords).NotTo(BeEmpty())
		Expect(newRecords[0].Spec.Entries).To(BeEmpty(), "the new record starts without entries")
		Expect(newRecords[0].Spec.Quarantine).NotTo(BeNil(), "and quarantined")
		for _, rec := range newRecords {
			for _, e := range rec.Spec.Entries {
				Expect(e.Instance.Name).NotTo(BeElementOf("a11", "b11"), "the new record never counts the old incarnation's")
			}
		}
		remove(ctx, "a11", "x11")
	})
	// replay sends the controller manager's recorded forced release of copy
	// name again, exactly, through a raw controller-manager client
	// presenting the token it was sent with (still the current tenure's).
	replay := func(name string) (int, string) {
		GinkgoHelper()
		w, ok := cmLog.releaseOf(name)
		Expect(ok).To(BeTrue(), "the controller manager's release of %s was recorded", name)
		cfg := cc.ControllerManagerConfig()
		cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				r = r.Clone(r.Context())
				r.Header.Set(fencingtoken.Header, w.token)
				return rt.RoundTrip(r)
			})
		})
		code, body, err := testenv.HTTPSend(cfg, w.method, w.path, w.contentType, w.body)
		Expect(err).NotTo(HaveOccurred())
		return code, body
	}
	held := func(g Gomega, name string) bool {
		return slices.Contains(get(context.Background(), g, name).Finalizers, runtimev1alpha1.FinalizerComputelet)
	}

	// §7 #12a and 12b: the forced release of the old incarnation's copy c
	// paused after admission while H is recreated and its computelet's new
	// session starts; then the release replayed after the replacement
	// holds a copy of a reused name.
	It("lets the replacement neither allocate nor activate while the old incarnation's forced release is paused, and refuses a replayed release (§7 #12a, 12b)", func(ctx SpecContext) {
		placeable(ctx)
		newCopy(ctx, "c12")
		newCopy(ctx, "e12")
		running(ctx, "c12")
		running(ctx, "e12")
		records := watchRecords(ctx, admin)
		// Every write of c by the controller manager is paused, its
		// retries of the release included.
		var pauses []*testenv.Pause
		for range 20 {
			pauses = append(pauses, cc.ArmPause("machineinstances/c12;holder="+electionHolder(ctx, policy.LeaseControllerManager)))
		}
		pause := pauses[0]
		old, cur := recreate(ctx)
		Eventually(pause.Paused).WithTimeout(time.Minute).Should(BeTrue(), "the controller manager's release of c is admitted and paused")
		n := serving(ctx, cur)

		By("while paused: the name has only the retired record, which holds c's entry")
		rec := record(ctx, Default)
		Expect(rec.Spec.HostUID).To(Equal(old))
		Expect(rec.Spec.Entries).To(ContainElement(HaveField("Instance.Name", "c12")))
		By("no reservation on H is admitted, and the pending d is not placed")
		d := newCopy(ctx, "d12")
		err := reserve(ctx, d)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Eventually(func(g Gomega) {
			c := get(ctx, g, "d12")
			g.Expect(c.Spec.HostRef).To(BeNil())
			g.Expect(c.Status.Conditions).To(ContainElement(And(HaveField("Type", runtimev1alpha1.ConditionHostScheduled),
				HaveField("Status", metav1.ConditionFalse), HaveField("Reason", runtimev1alpha1.ReasonNoFit))))
		}).WithTimeout(time.Minute).Should(Succeed())
		By("e's release went on; the new incarnation's hypervisor cannot hold e again (F-add)")
		Eventually(held).WithArguments("e12").WithTimeout(time.Minute).Should(BeFalse())
		hc, err := client.New(cc.HostConfig(host, hostIP), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		e := get(ctx, Default, "e12")
		e.Finalizers = append(e.Finalizers, runtimev1alpha1.FinalizerComputelet)
		err = hc.Update(ctx, e)
		// Two layers refuse it: the boundary shows the hypervisor nothing
		// recorded with a gone incarnation (404), and F-add (403).
		Expect(apierrors.IsNotFound(err) || apierrors.IsForbidden(err)).To(BeTrue(), "F-add on a copy of the gone incarnation: %v", err)
		By("no gate of the new incarnation passed: the new session made no gated call")
		for _, name := range []string{"c12", "e12", "d12"} {
			Expect(gatedCalls(n, name)).To(BeEmpty(), name)
		}
		Expect(held(Default, "c12")).To(BeTrue(), "c is still held: its release is paused")
		Expect(rec.Spec.HostUID).To(Equal(record(ctx, Default).Spec.HostUID), "still the retired record")

		By("released: c's hold goes, the retired record drains and goes, and the replacement's is created InventoryPending")
		for _, p := range pauses {
			p.Release()
		}
		Eventually(held).WithArguments("c12").WithTimeout(time.Minute).Should(BeFalse())
		Eventually(func() []runtimev1alpha1.HostAllocation { return records.of(cur) }).WithTimeout(time.Minute).ShouldNot(BeEmpty())
		first := records.of(cur)[0]
		Expect(first.Spec.Entries).To(BeEmpty())
		Expect(first.Spec.Quarantine).NotTo(BeNil())
		Expect(first.Spec.Quarantine.Reason).To(Equal(runtimev1alpha1.QuarantineInventoryPending))

		By("the operator removes the old incarnation's copies and machines; d places on the new incarnation")
		for _, name := range []string{"c12", "e12"} {
			inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
			Expect(admin.Delete(ctx, inst)).To(Succeed())
			Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), inst).Should(Satisfy(apierrors.IsNotFound))
			removeMachine(ctx, name)
		}
		Eventually(boundTo(ctx, "d12")).WithTimeout(time.Minute).Should(Equal(cur))
		running(ctx, "d12")

		By("§7 #12b: the replacement holds d and a copy named e again; the old releases replayed")
		newCopy(ctx, "e12")
		running(ctx, "e12")
		Eventually(held).WithArguments("e12").WithTimeout(time.Minute).Should(BeTrue())
		code, body := replay("e12")
		Expect(code).To(BeNumerically(">=", 400), "the replay of e's release on the reused name is refused: %s", body)
		code, body = replay("c12")
		Expect(code).To(Equal(http.StatusNotFound), "the replay of c's release finds nothing: a no-op: %s", body)
		Consistently(func(g Gomega) {
			g.Expect(held(g, "e12")).To(BeTrue())
			g.Expect(held(g, "d12")).To(BeTrue())
			r := record(ctx, g)
			g.Expect(r.Spec.HostUID).To(Equal(cur))
			g.Expect(r.Spec.Entries).To(ContainElements(HaveField("Instance.Name", "d12"), HaveField("Instance.Name", "e12")))
		}).WithTimeout(2 * time.Second).Should(Succeed())
		remove(ctx, "d12", "e12")
	})

	// §7 #12r: the scheduler's reservation on H paused after admission
	// (under the old UID) while H is recreated.
	It("never lets the new incarnation inherit a reservation paused across the recreation (§7 #12r)", func(ctx SpecContext) {
		placeable(ctx)
		records := watchRecords(ctx, admin)
		// The computelet held meanwhile: the Host does not change, so the
		// scheduler's next write of the record is the reservation.
		comp.Pause()
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(record(ctx, g).Spec.Capacity.HostResourceVersion).To(Equal(h.ResourceVersion), "the record follows the Host: no write of it is due")
		}).Should(Succeed())
		from := schedLog.count()
		pause := cc.ArmPause("hostallocations/" + host + ";holder=" + electionHolder(ctx, policy.LeaseScheduler))
		r := newCopy(ctx, "r12")
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		comp.Resume()
		w, ok := schedLog.at(from)
		Expect(ok).To(BeTrue())
		Expect(string(w.body)).To(ContainSubstring(string(r.UID)), "the paused write is r's reservation")

		// The scheduler stopped with its reservation in flight: nothing
		// writes the record until the paused reservation commits, so it
		// commits into the retired record (the branch the sweep must undo).
		sched.Stop()
		old, cur := recreate(ctx)
		pause.Release()
		By("the reservation commits into the retired record")
		Eventually(func() bool {
			for _, rec := range records.of(old) {
				if slices.ContainsFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return e.InstanceUID == r.UID }) {
					return true
				}
			}
			return false
		}).WithTimeout(time.Minute).Should(BeTrue())
		runScheduler()
		By("the sweep removes it with the retired record; the new record never inherits it")
		Eventually(func() []runtimev1alpha1.HostAllocation { return records.of(cur) }).WithTimeout(2 * time.Minute).ShouldNot(BeEmpty())
		Expect(records.of(cur)[0].Spec.Entries).To(BeEmpty())
		By("r is placed afresh on the new incarnation")
		Eventually(boundTo(ctx, "r12")).WithTimeout(time.Minute).Should(Equal(cur))
		remove(ctx, "r12")
	})

	// §7 #12d: the scheduler's bind of b to {H, old} paused after
	// admission while H is recreated.
	It("never holds, activates or counts a bind paused across the recreation, nor quarantines the host for it (§7 #12d)", func(ctx SpecContext) {
		placeable(ctx)
		records := watchRecords(ctx, admin)
		pause := cc.ArmPause("machineinstances/b12d;holder=" + electionHolder(ctx, policy.LeaseScheduler))
		newCopy(ctx, "b12d")
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		// The scheduler stopped with its bind in flight: b's revision does
		// not move until the paused bind commits, to the dead incarnation.
		sched.Stop()
		old, cur := recreate(ctx)
		n := serving(ctx, cur)
		pause.Release()
		By("the bind commits to the dead incarnation")
		Eventually(boundTo(ctx, "b12d")).WithTimeout(time.Minute).Should(Equal(old))
		runScheduler()
		Eventually(func() []runtimev1alpha1.HostAllocation { return records.of(cur) }).WithTimeout(2 * time.Minute).ShouldNot(BeEmpty())
		By("then no hold, no gate, no count, and no quarantine for it")
		Consistently(func(g Gomega) {
			g.Expect(held(g, "b12d")).To(BeFalse(), "no hold of the new incarnation on it")
			g.Expect(gatedCalls(n, "b12d")).To(BeEmpty(), "no gate passes")
			for _, rec := range records.of(cur) {
				g.Expect(rec.Spec.Entries).NotTo(ContainElement(HaveField("Instance.Name", "b12d")), "the new record never counts it")
				if q := rec.Spec.Quarantine; q != nil {
					g.Expect(q.Reason).NotTo(BeElementOf(runtimev1alpha1.QuarantineMissingReservation, runtimev1alpha1.QuarantineMissingRecord),
						"the host is not quarantined for a stale-incarnation binding")
				}
			}
		}).WithTimeout(5 * time.Second).Should(Succeed())
		remove(ctx, "b12d")
	})

	// §7 #26 (its full form; the envtest form is test/envtest's
	// recovery spec): the controller manager's process stopped while H is
	// deleted and registered again at once, and the replacement is Ready.
	It("recovers the old incarnation's copy once the controller manager is back, and leaves the new incarnation and its Lease alone (§7 #26)", func(ctx SpecContext) {
		placeable(ctx)
		newCopy(ctx, "o26")
		running(ctx, "o26")
		lease := func(g Gomega) *coordinationv1.Lease {
			l := &coordinationv1.Lease{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, l)).To(Succeed())
			return l
		}
		recovery := func(g Gomega, name string) *metav1.Condition {
			return meta.FindStatusCondition(get(ctx, g, name).Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
		}

		By("the controller manager's process stopped; H deleted and registered again at once")
		cm.Stop()
		cmRunning := false
		DeferCleanup(func() {
			if !cmRunning {
				runControllerManager()
			}
		})
		old, cur := recreate(ctx)
		By("the replacement Ready, its Lease naming it")
		var holder string
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.UID).To(Equal(cur))
			g.Expect(meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			l := lease(g)
			g.Expect(hostlease.Of(cur, l)).NotTo(BeNil())
			holder = *l.Spec.HolderIdentity
		}).WithTimeout(time.Minute).Should(Succeed())
		// The new incarnation's evidence never speaks for the old one, and
		// nothing marks either lost.
		unaffected := func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.UID).To(Equal(cur))
			g.Expect(hosteligibility.Lost(h)).To(BeFalse(), "the new incarnation is not Lost")
			l := lease(g)
			g.Expect(hostlease.Of(old, l)).To(BeNil(), "the Lease never names the old incarnation")
			g.Expect(*l.Spec.HolderIdentity).To(Equal(holder), "the new incarnation's session keeps its Lease")
			g.Expect(l.Annotations).NotTo(HaveKey(runtimev1alpha1.AnnotationLost))
		}
		Consistently(func(g Gomega) {
			unaffected(g)
			c := recovery(g, "o26")
			g.Expect(c == nil || c.Reason != runtimev1alpha1.ReasonHostLost).To(BeTrue(), "nothing declares the loss while the controller manager is down")
			g.Expect(held(g, "o26")).To(BeTrue(), "nor releases its hold")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the controller manager started: the old incarnation's copy asks for recovery, incarnation replaced, and is force-released")
		runControllerManager()
		cmRunning = true
		Eventually(func(g Gomega) {
			c := recovery(g, "o26")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostLost))
			g.Expect(c.Message).To(ContainSubstring("incarnation %s was replaced by %s", old, cur))
		}).WithTimeout(time.Minute).Should(Succeed())
		Eventually(held).WithArguments("o26").WithTimeout(time.Minute).Should(BeFalse())

		By("the operator removes the old incarnation's machine, which the new one keeps as foreign")
		removeMachine(ctx, "o26")
		By("a copy placed on the new incarnation, while the old copy is still bound to the old one: held, never asked to recover")
		newCopy(ctx, "n26")
		Eventually(boundTo(ctx, "n26")).WithTimeout(time.Minute).Should(Equal(cur))
		running(ctx, "n26")
		Eventually(held).WithArguments("n26").WithTimeout(time.Minute).Should(BeTrue())
		Consistently(func(g Gomega) {
			unaffected(g)
			g.Expect(boundTo(ctx, "o26")(g)).To(Equal(old), "the old copy stays as it was")
			g.Expect(held(g, "n26")).To(BeTrue())
			g.Expect(recovery(g, "n26")).To(BeNil())
		}).WithTimeout(5 * time.Second).Should(Succeed())
		remove(ctx, "o26", "n26")
	})

	// lose kills H's computelet and waits until the hostwatch declares the
	// incarnation Lost; it returns the Host as declared, with its
	// quarantine's end.
	lose := func(ctx context.Context) *runtimev1alpha1.Host {
		GinkgoHelper()
		comp.Kill()
		h := &runtimev1alpha1.Host{}
		Eventually(func(g Gomega) {
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(hosteligibility.Lost(h)).To(BeTrue())
			g.Expect(h.Status.QuarantineUntil).NotTo(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		return h
	}
	// deleteHost deletes h as a cell admin.
	deleteHost := func(ctx context.Context, h *runtimev1alpha1.Host) {
		GinkgoHelper()
		Expect(admin.Delete(ctx, h, client.Preconditions{UID: &h.UID})).To(Succeed())
		Eventually(admin.Get).WithArguments(ctx, client.ObjectKey{Name: host}, &runtimev1alpha1.Host{}).Should(Satisfy(apierrors.IsNotFound))
	}
	// returnToService has an operator remove the Lease's lost marker and
	// run H's computelet again: its heartbeat registers a new incarnation.
	returnToService := func(ctx context.Context) {
		GinkgoHelper()
		lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}}
		Expect(client.IgnoreNotFound(admin.Patch(ctx, lease, client.RawPatch(types.MergePatchType,
			[]byte(`{"metadata":{"annotations":{"`+runtimev1alpha1.AnnotationLost+`":null}}}`))))).To(Succeed())
		runComputelet()
	}
	retiredUntil := func(ctx context.Context, old types.UID) func(g Gomega) *metav1.Time {
		return func(g Gomega) *metav1.Time {
			rec := record(ctx, g)
			g.Expect(rec.Spec.HostUID).To(Equal(old))
			return rec.Spec.LostQuarantineUntil
		}
	}

	// §7 #40: a Lost incarnation's quarantine outlives it in its retired
	// record: (a) its own deadline, when the scheduler saw the Host's last
	// state; (b) a full quarantine from now, when it saw only a tombstone;
	// (c) a cell admin releases it with a reason; (d) the scheduler cannot
	// lower it.
	It("carries a Lost incarnation's quarantine in its retired record, conservatively when its deadline is unknown, released only by an admin (§7 #40)", func(ctx SpecContext) {
		const quarantine = 20 * time.Second
		spec := cellConfig()
		spec.LostHostQuarantine.Duration = quarantine
		testenv.SetCellConfiguration(ctx, admin, spec)
		DeferCleanup(func(ctx context.Context) { testenv.SetCellConfiguration(ctx, admin, cellConfig()) })
		placeable(ctx)
		newCopy(ctx, "l40")
		running(ctx, "l40")

		By("(a) H Lost, then deleted while the scheduler runs: the retired record carries its deadline")
		lost := lose(ctx)
		deleteHost(ctx, lost)
		Eventually(retiredUntil(ctx, lost.UID)).WithTimeout(time.Minute).Should(
			HaveField("Time", BeTemporally("~", lost.Status.QuarantineUntil.Time, time.Second)))

		By("(d) the scheduler cannot lower it")
		l := &coordinationv1.Lease{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler}, l)).To(Succeed())
		token := fencingtoken.Of(l).String()
		cfg := cc.SchedulerConfig()
		cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				r = r.Clone(r.Context())
				r.Header.Set(fencingtoken.Header, token)
				return rt.RoundTrip(r)
			})
		})
		sc, err := client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		rec := record(ctx, Default)
		rec.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Now().Add(-time.Minute)}
		err = sc.Update(ctx, rec)
		// Two layers refuse it: the record's validation (422) and allocadmission (403).
		Expect(apierrors.IsInvalid(err) || apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("cell admin"))

		By("(c) a cell admin releases it with a reason: lowered, the reason kept")
		const reason = "fenced by the operator (§7 #40)"
		records := watchRecords(ctx, admin)
		var releasedAt string
		Eventually(func(g Gomega) {
			rec := record(ctx, g)
			g.Expect(rec.Spec.HostUID).To(Equal(lost.UID))
			if rec.Annotations == nil {
				rec.Annotations = map[string]string{}
			}
			rec.Annotations[runtimev1alpha1.AnnotationQuarantineReleaseReason] = reason
			rec.Spec.LostQuarantineUntil = nil
			g.Expect(admin.Update(ctx, rec)).To(Succeed())
			// The write as stored.
			g.Expect(rec.Spec.LostQuarantineUntil).To(BeNil())
			g.Expect(rec.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationQuarantineReleaseReason, reason))
			releasedAt = rec.ResourceVersion
		}).Should(Succeed())
		By("(c) the release is durable: no later version of the retired record raises it again, and the record goes before the old deadline")
		Eventually(admin.Get).WithArguments(ctx, client.ObjectKey{Name: host}, &runtimev1alpha1.HostAllocation{}).
			WithTimeout(time.Until(lost.Status.QuarantineUntil.Time)).Should(Satisfy(apierrors.IsNotFound), "the retired record drains and goes")
		after := false
		for _, rec := range records.of(lost.UID) {
			after = after || rec.ResourceVersion == releasedAt
			if after {
				Expect(rec.Spec.LostQuarantineUntil).To(BeNil(), "revision %s raised the released quarantine again", rec.ResourceVersion)
				Expect(rec.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationQuarantineReleaseReason, reason))
			}
		}
		Expect(after).To(BeTrue(), "the watch saw the release")
		returnToService(ctx)
		inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "l40"}}
		Expect(admin.Delete(ctx, inst)).To(Succeed())
		removeMachine(ctx, "l40")
		Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), inst).WithTimeout(time.Minute).Should(Satisfy(apierrors.IsNotFound))
		placeable(ctx)

		By("(b) H Lost and deleted while the scheduler is stopped: a full quarantine from when the scheduler sees the tombstone")
		newCopy(ctx, "l40b")
		running(ctx, "l40b")
		// Stopped before the loss: the record never mirrored the Host's deadline.
		sched.Stop()
		lost = lose(ctx)
		deleteHost(ctx, lost)
		// The two candidate deadlines, seconds apart on the record: the old
		// one and a quarantine from the tombstone, at least 3 s later.
		Eventually(time.Now).WithTimeout(10 * time.Second).Should(BeTemporally(">", lost.Status.QuarantineUntil.Add(3*time.Second-quarantine)))
		started := time.Now()
		runScheduler()
		Eventually(retiredUntil(ctx, lost.UID)).WithTimeout(time.Minute).Should(
			HaveField("Time", BeTemporally(">=", started.Add(quarantine-time.Second))))
		Expect(retiredUntil(ctx, lost.UID)(Default).Time).To(BeTemporally(">", lost.Status.QuarantineUntil.Time),
			"not the old deadline, which the scheduler never saw")
		returnToService(ctx)
		inst = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "l40b"}}
		Expect(admin.Delete(ctx, inst)).To(Succeed())
		removeMachine(ctx, "l40b")
		Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), inst).WithTimeout(time.Minute).Should(Satisfy(apierrors.IsNotFound))
		placeable(ctx)
	})
})
