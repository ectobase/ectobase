// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package autonomy_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// monitor watches both backends and the cell all the time, and keeps what
// breaks a rule. No rule is about VMs: a lost host may still run its old one.
//
// At a backend, on every state it stores of a subject (none is missed):
//   - at most one holder is above the watermark. This is stricter than what the
//     backends promise, which is that a holder below the active epoch is
//     refused too: here the old one has to be fenced before the next is taken.
//   - the watermark of a subject that was ever delegated never goes down.
//
// In the cell:
//   - the epoch recorded for an assignment never goes down.
//   - a Complete Fence of the cell's is in force at both backends.
//   - at most one execution of an assignment has a host authorized for a volume
//     without a Complete Fence of its epoch. This one is polled.
type monitor struct {
	central func() bool // whether it is up

	mu       sync.Mutex
	broken   []string
	meant    []string                        // what specs made happen (means)
	states   map[string]subject.SubjectState // by backend and subject
	stored   int                             // how many states were seen
	epochs   map[types.UID]int64             // by assignment
	followed *timeline
}

const (
	storageBackend = "storage"
	networkBackend = "network"
)

func newMonitor(central func() bool) *monitor {
	return &monitor{central: central, states: map[string]subject.SubjectState{}, epochs: map[types.UID]int64{}}
}

func (m *monitor) violated(format string, args ...any) {
	what := fmt.Sprintf(format, args...)
	if !slices.Contains(m.broken, what) && !slices.Contains(m.meant, what) {
		m.broken = append(m.broken, what)
	}
}

// means takes the one violation what as what a spec made happen: it is there, and
// counts no more. Every other one still does.
func (m *monitor) means(format string, args ...any) {
	GinkgoHelper()
	what := fmt.Sprintf(format, args...)
	m.mu.Lock()
	defer m.mu.Unlock()
	Expect(m.broken).To(ContainElement(what))
	m.meant = append(m.meant, what)
	m.broken = slices.DeleteFunc(m.broken, func(b string) bool { return b == what })
}

// violations are the rules broken so far.
func (m *monitor) violations() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.broken)
}

// unfenced are the holders of st above its watermark.
func unfenced(st subject.SubjectState) []string {
	var ids []string
	for id, h := range st.Holders {
		if h.Epoch > st.FencedUpTo {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// backend judges every state that the backend called name stores.
func (m *monitor) backend(name string) func(string, subject.SubjectState) {
	return func(subj string, st subject.SubjectState) {
		m.mu.Lock()
		defer m.mu.Unlock()
		was := m.states[name+" "+subj]
		if ids := unfenced(st); len(ids) > 1 {
			m.violated("the %s backend has %d holders of %s that are not fenced: %s", name, len(ids), subj, strings.Join(ids, ", "))
		}
		if was.Delegation != nil && st.FencedUpTo < was.FencedUpTo {
			m.violated("the watermark of %s at the %s backend went from %d down to %d", subj, name, was.FencedUpTo, st.FencedUpTo)
		}
		m.states[name+" "+subj] = st
		m.stored++
		m.followed.stored(name, subj, was, st)
	}
}

// watch has the monitor judge what both backends store and what happens in
// cell, until the suite ends.
func (m *monitor) watch(cell *testenv.Cell, volumes *fake.VolumeRuntime, network *fake.NetworkRuntime) {
	GinkgoHelper()
	volumes.Observe(m.backend(storageBackend))
	network.Observe(m.backend(networkBackend))

	ctx, cancel := context.WithCancel(context.Background())
	DeferCleanup(cancel)
	c, err := cache.New(cell.AdminConfig(), cache.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	for obj, see := range map[client.Object]func(any){
		&runtimev1alpha1.MachineInstance{}: func(o any) { m.instance(o.(*runtimev1alpha1.MachineInstance)) },
		&runtimev1alpha1.Fence{}:           func(o any) { m.fence(o.(*runtimev1alpha1.Fence)) },
		&runtimev1alpha1.Host{}:            func(o any) { m.host(o.(*runtimev1alpha1.Host)) },
	} {
		informer, err := c.GetInformer(ctx, obj)
		Expect(err).NotTo(HaveOccurred())
		_, err = informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{AddFunc: see, UpdateFunc: func(_, now any) { see(now) }})
		Expect(err).NotTo(HaveOccurred())
	}
	go func() {
		defer GinkgoRecover()
		Expect(c.Start(ctx)).To(Succeed())
	}()
	Expect(c.WaitForCacheSync(ctx)).To(BeTrue())

	reader, err := client.New(cell.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	go func() {
		for ctx.Err() == nil {
			m.authorized(ctx, reader)
			time.Sleep(100 * time.Millisecond)
		}
	}()
}

// instance judges an instance of the cell.
func (m *monitor) instance(i *runtimev1alpha1.MachineInstance) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if x := i.Status.Execution; i.Spec.Role == runtimev1alpha1.RoleAssignment && x != nil {
		if last := m.epochs[i.UID]; x.Epoch < last {
			m.violated("the epoch recorded in the cell for %s went from %d down to %d", i.Name, last, x.Epoch)
		}
		m.epochs[i.UID] = x.Epoch
	}
	m.followed.instance(i)
}

// fence judges a Fence of the cell's own. Both backends have it before it is
// Complete, and what they store is seen at once.
func (m *monitor) fence(f *runtimev1alpha1.Fence) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if f.Spec.AssignmentRef == nil || !lifecycle.Complete(f) {
		return
	}
	for _, v := range f.Spec.Volumes {
		if at := m.states[storageBackend+" "+string(v.VolumeUID)].FencedUpTo; at < v.UpToEpoch {
			m.violated("Fence %s is Complete, and the storage backend has volume %s fenced up to %d, not %d", f.Name, v.VolumeUID, at, v.UpToEpoch)
		}
	}
	if n := f.Spec.Network; n != nil {
		for _, nic := range n.Interfaces {
			subj := string(n.MachineUID) + "/" + nic
			if at := m.states[networkBackend+" "+subj].FencedUpTo; at < n.UpToEpoch {
				m.violated("Fence %s is Complete, and the network backend has %s fenced up to %d, not %d", f.Name, subj, at, n.UpToEpoch)
			}
		}
	}
	m.followed.fence(f)
}

func (m *monitor) host(h *runtimev1alpha1.Host) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.followed.hostLost(h)
}

// authorized judges the hosts that the cell shows as authorized for a volume.
// The Fences are read after the grants, so one that completed in between hides
// an overlap here, and none is made up. The backends' own states have no such
// gap.
func (m *monitor) authorized(ctx context.Context, c client.Reader) {
	grants, fences := &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.FenceList{}
	if c.List(ctx, grants) != nil || c.List(ctx, fences) != nil {
		return
	}
	open := map[string][]string{}
	for i := range grants.Items {
		g := &grants.Items[i]
		ref, volume := g.Spec.AssignmentRef, types.UID(g.Labels[storagev1alpha1.LabelVolumeUID])
		if ref == nil || g.Status.Authorization == nil || slices.ContainsFunc(fences.Items, func(f runtimev1alpha1.Fence) bool {
			return f.Spec.AssignmentRef != nil && f.Spec.AssignmentRef.UID == ref.UID && lifecycle.Complete(&f) &&
				slices.ContainsFunc(f.Spec.Volumes, func(v runtimev1alpha1.FenceVolume) bool {
					return v.VolumeUID == volume && v.UpToEpoch >= g.Spec.Epoch
				})
		}) {
			continue
		}
		k := string(ref.UID) + "/" + string(volume)
		open[k] = append(open[k], g.Name)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, names := range open {
		if len(names) > 1 {
			m.violated("the cell shows hosts authorized for %d executions of %s with no Complete Fence between them: %s", len(names), k, strings.Join(names, ", "))
		}
	}
}

// timeline tells what happens to one Machine, in rows of what was observed at
// both backends and in the cell. The monitor feeds it; a spec adds what it saw
// itself (note).
type timeline struct {
	mon     *monitor
	machine *machine
	base    int64 // the assignment's epoch
	began   time.Time

	epoch    int64
	host     string
	frozen   bool
	ran      int64 // the last epoch seen running
	bound    int64
	complete map[string]bool
	lost     map[string]bool
	rows     []string
}

// follow begins the timeline of x, the assignment of m that runs in the cell.
func (m *monitor) follow(of *machine, x *runtimev1alpha1.MachineInstance) *timeline {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := &timeline{mon: m, machine: of, base: x.Spec.Epoch, began: time.Now(), epoch: x.Status.Execution.Epoch, host: x.Status.Execution.HostRef.Name,
		complete: map[string]bool{}, lost: map[string]bool{}}
	t.ran, t.bound = t.epoch, t.epoch
	m.followed = t
	return t
}

// note adds what the spec itself observed.
func (t *timeline) note(format string, args ...any) {
	t.mon.mu.Lock()
	defer t.mon.mu.Unlock()
	t.add(format, args...)
}

// add adds a row, with what is known at this moment. The monitor is locked.
func (t *timeline) add(format string, args ...any) {
	central := "down"
	if t.mon.central() {
		central = "up"
	}
	t.rows = append(t.rows, strings.Join([]string{fmt.Sprintf("%.1fs", time.Since(t.began).Seconds()), central, fmt.Sprint(t.epoch), t.host,
		t.holder(t.mon.states[storageBackend+" "+t.machine.volume]), t.holder(t.mon.states[networkBackend+" "+t.machine.nic()]), fmt.Sprintf(format, args...)}, "\t"))
}

// machineEpoch is e of a subject as an epoch of the Machine: a volume counts
// its own.
func (t *timeline) machineEpoch(st subject.SubjectState, e int64) int64 {
	if st.Delegation == nil {
		return e
	}
	return t.base + e - st.Delegation.BaseEpoch
}

// holder is the holder a backend does not refuse.
func (t *timeline) holder(st subject.SubjectState) string {
	ids := unfenced(st)
	if len(ids) == 0 {
		return "none"
	}
	var out []string
	for _, id := range ids {
		out = append(out, fmt.Sprintf("epoch %d", t.machineEpoch(st, st.Holders[id].Epoch)))
	}
	return strings.Join(out, " and ")
}

func (t *timeline) stored(backend, subj string, was, st subject.SubjectState) {
	if t == nil || subj != t.machine.volume && subj != t.machine.nic() {
		return
	}
	if st.FencedUpTo > was.FencedUpTo {
		t.add("The %s backend refuses every epoch up to %d from now on.", backend, t.machineEpoch(st, st.FencedUpTo))
	}
	if now := t.holder(st); now != "none" && now != t.holder(was) {
		t.add("The %s backend accepts %s.", backend, now)
	}
}

func (t *timeline) instance(i *runtimev1alpha1.MachineInstance) {
	if t == nil || i.Spec.MachineRef.UID != t.machine.UID {
		return
	}
	switch x := i.Status.Execution; {
	case i.Spec.Role == runtimev1alpha1.RoleAssignment && x != nil:
		if x.Epoch > t.epoch {
			was := t.epoch
			t.epoch, t.host, t.frozen = x.Epoch, "none", false
			t.add("The cell raises the epoch from %d to %d.", was, x.Epoch)
		}
		if x.FenceReason != "" && !t.frozen {
			t.frozen = true
			t.add("The cell gives epoch %d up (%s) and asks both backends to fence it.", x.Epoch, x.FenceReason)
		}
	case i.Spec.Role == runtimev1alpha1.RoleExecution && i.Spec.Epoch >= t.epoch && i.Spec.HostRef != nil:
		if i.Spec.Epoch > t.bound {
			t.bound, t.host = i.Spec.Epoch, i.Spec.HostRef.Name
			t.add("The cell places epoch %d on %s.", i.Spec.Epoch, t.host)
		}
		if i.Spec.Epoch > t.ran && meta.IsStatusConditionTrue(i.Status.Conditions, runtimev1alpha1.ConditionReady) {
			t.ran = i.Spec.Epoch
			t.add("%s reports that the Machine runs there at epoch %d.", t.host, i.Spec.Epoch)
		}
	}
}

func (t *timeline) fence(f *runtimev1alpha1.Fence) {
	if t == nil || f.Spec.MachineRef.UID != t.machine.UID || t.complete[f.Name] {
		return
	}
	t.complete[f.Name] = true
	t.add("The cell's Fence of epoch %d is complete: both backends confirmed it.", f.Spec.Epoch)
}

func (t *timeline) hostLost(h *runtimev1alpha1.Host) {
	if t == nil || h.Name != t.host || !hosteligibility.Lost(h) || t.lost[h.Name] {
		return
	}
	t.lost[h.Name] = true
	t.add("The cell declares %s lost: it stopped renewing its Lease.", h.Name)
}

// timelineFile names the file that the main case's timeline is written to as
// well, if it is set.
const timelineFile = "ECTOBASE_TIMELINE"

// end ends the timeline: what follows is the spec cleaning up.
func (t *timeline) end() {
	t.mon.mu.Lock()
	defer t.mon.mu.Unlock()
	t.mon.followed = nil
}

// print ends the timeline and prints it.
func (t *timeline) print(title string) {
	GinkgoHelper()
	t.end()
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n\n", title)
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "TIME\tCENTRAL\tEPOCH\tHOST\tSTORAGE HOLDER\tNETWORK HOLDER\tWHAT HAPPENED")
	for _, r := range t.rows {
		_, _ = fmt.Fprintln(w, r)
	}
	Expect(w.Flush()).To(Succeed())
	fmt.Fprint(&b, "\nA holder is the one execution that a backend does not refuse. The backends are fakes: this shows\n"+
		"the order of the steps, and nothing about Ceph or evpn. It does not say that only one VM runs.\n")
	GinkgoWriter.Println(b.String())
	if path := os.Getenv(timelineFile); path != "" {
		Expect(os.WriteFile(path, []byte(b.String()), 0o644)).To(Succeed())
	}
}

// violate breaks both rules for backends, on a storage backend of its own: an
// attachment of a later epoch is published beside one that nobody fenced, and
// the backend comes back with an older record.
func violate(ctx context.Context, m *monitor) {
	GinkgoHelper()
	backend := fake.NewVolumeRuntime()
	backend.Observe(m.backend(storageBackend))
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(GinkgoT(), backend.Register))
	_, err := c.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v", SizeBytes: 1})
	Expect(err).NotTo(HaveOccurred())
	for epoch := range int64(2) {
		_, err := c.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{VolumeId: "v", AttachmentId: fmt.Sprintf("a.%d", epoch+1), Epoch: epoch + 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE})
		Expect(err).NotTo(HaveOccurred())
	}
	delegation := &subject.DelegationState{UpToEpoch: 10}
	m.backend(storageBackend)("v", subject.SubjectState{Delegation: delegation, FencedUpTo: 5})
	m.backend(storageBackend)("v", subject.SubjectState{Delegation: delegation, FencedUpTo: 3})
}
