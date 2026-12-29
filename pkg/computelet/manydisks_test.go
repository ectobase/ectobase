// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// These tests cover a VM with many disks, whose guest stands still in a live migration
// until the source let go of all of them and the target took them over.

// diskNames are the names of n disks.
func diskNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("d%02d", i)
	}
	return names
}

// diskCalls stands between the host and its volume plugin. It counts the calls of a
// method for each disk, and how many run at the same time.
type diskCalls struct {
	grpc.ClientConnInterface
	method string
	// do, if set, makes the call for the disk, or not.
	do func(ctx context.Context, disk string, call func() error) error

	mu            sync.Mutex
	made          map[string]int
	running, most int
}

func (c *diskCalls) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	call := func() error { return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...) }
	if method != c.method {
		return call()
	}
	disk := strings.TrimPrefix(args.(interface{ GetVolumeId() string }).GetVolumeId(), "vu-")
	c.mu.Lock()
	if c.made == nil {
		c.made = map[string]int{}
	}
	c.made[disk]++
	c.running++
	c.most = max(c.most, c.running)
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.running--
		c.mu.Unlock()
	}()
	if c.do != nil {
		return c.do(ctx, disk, call)
	}
	return call()
}

// calls returns how often the method was called for each disk since the last time.
func (c *diskCalls) calls() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	made := c.made
	c.made = nil
	return made
}

// wantCalls checks that the method was called once for each of disks, and for no other.
func (c *diskCalls) wantCalls(t *testing.T, disks ...string) {
	t.Helper()
	made := c.calls()
	for _, d := range disks {
		if made[d] != 1 {
			t.Errorf("%s: %d calls, want 1", d, made[d])
		}
	}
	if len(made) != len(disks) {
		t.Errorf("calls for the disks %v, want %v", made, disks)
	}
}

// together lets no call through before n of them run at the same time.
func together(n int) func(context.Context, string, func() error) error {
	var arrived sync.WaitGroup
	arrived.Add(n)
	var mu sync.Mutex
	left := n
	return func(ctx context.Context, _ string, call func() error) error {
		mu.Lock()
		if left > 0 {
			left--
			arrived.Done()
		}
		mu.Unlock()
		all := make(chan struct{})
		go func() { arrived.Wait(); close(all) }()
		select {
		case <-all:
			return call()
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
}

// journalAt has the host go on with the journal in dir, as after a restart, and returns
// its volume plugin's calls of method.
func (h *harness) journalAt(t *testing.T, dir, annotation, method string) *diskCalls {
	t.Helper()
	h.r.journal = openVerified(t, dir, annotation)
	h.volumePluginC = volumepluginv1alpha1.NewVolumePluginClient(NewSession(h.r.journal).Conn(h.volumeConn, fakeVolumes))
	c := &diskCalls{ClientConnInterface: &countingConn{ClientConnInterface: h.volumeConn, log: h.calls}, method: method}
	h.r.serveVolumes(volumesOn(h.r.journal, fakeVolumes, c))
	return c
}

// migratedAway is a host whose VM with disks has moved away.
func migratedAway(t *testing.T, disks []string) (*harness, *runtimev1alpha1.MachineInstance, *diskCalls) {
	t.Helper()
	inst := boundInstance(withVolumes(disks...), migratingTo(testEndpoint), func(inst *runtimev1alpha1.MachineInstance) {
		inst.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		inst.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: testEndpoint, AttemptID: AttemptID(inst), Phase: runtimev1alpha1.InstanceMigrationSucceeded}
	})
	objs := []client.Object{inst}
	grants := make([]*runtimev1alpha1.VolumeAttachment, 0, len(disks))
	for _, d := range disks {
		grants = append(grants, volumeGrant(d, connected, boundAt(1)))
		objs = append(objs, grants[len(grants)-1])
	}
	h := newHarness(t, objs...)
	h.signs()
	c := h.journalAt(t, initDir(t), "", unstageMethod)
	h.staged(t, inst, grants...)
	return h, inst, c
}

// takingOver is a host that is to take over the disks of a VM that moved to it.
func takingOver(t *testing.T, disks []string) (*harness, *diskCalls) {
	t.Helper()
	objs := []client.Object{boundInstance(promotable, withVolumes(disks...)), boundGrant(atEpoch2, withFinalizer)}
	for _, d := range disks {
		objs = append(objs, volumeGrant(d, connected, ofPromotable))
	}
	h := newHarness(t, objs...)
	c := h.journalAt(t, initDir(t), "", promoteVolume)
	h.target(t, disks...)
	return h, c
}

// written has the grant copies of disks say what the host wrote on them.
func (h *harness) written(t *testing.T, disks ...string) {
	t.Helper()
	h.mu.Lock()
	said := map[string]map[string]string{}
	for _, obj := range h.applied {
		if va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok && len(va.Annotations) > 0 {
			said[*va.Name] = va.Annotations
		}
	}
	h.mu.Unlock()
	for _, d := range disks {
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web." + d}, va); err != nil {
			t.Fatal(err)
		}
		va.Annotations = said[va.Name]
		if err := h.r.Update(t.Context(), va); err != nil {
			t.Fatal(err)
		}
	}
}

// promotes returns the state of the last Promote of each disk on record, and what is unresolved.
func promotes(j *Journal) (last map[string]JournalState, open []string) {
	last = map[string]JournalState{}
	for _, e := range j.Entries() {
		if e.Op != JournalPromote || e.Key.Kind != AttachmentVolume {
			continue
		}
		disk := strings.TrimPrefix(e.Key.Name, "vu-")
		last[disk] = e.State
		if e.State != JournalCompleted && e.Resolved == "" {
			open = append(open, disk)
		}
	}
	slices.Sort(open)
	return last, slices.Compact(open)
}

func without(disks []string, but ...string) []string {
	return slices.DeleteFunc(slices.Clone(disks), func(d string) bool { return slices.Contains(but, d) })
}

// 24 slow disks take two rounds of calls, not 24.
func TestManyDisksAreLetGoAtOnce(t *testing.T) {
	disks := diskNames(24)
	h, inst, c := migratedAway(t, disks)
	c.do = together(16)
	if err := h.r.letGoVolumes(t.Context(), inst); err != nil {
		t.Fatal(err)
	}
	if c.most != 16 {
		t.Errorf("%d disks at the same time, want 16", c.most)
	}
	c.wantCalls(t, disks...)
	for _, d := range disks {
		h.wantSaid(t, d, 1, flushed, false)
	}
}

// Whatever becomes of one disk, the host lets go of the others, and says so. The next
// pass asks only for those that are left.
func TestADiskHoldsUpNoOtherThatIsLetGo(t *testing.T) {
	disks := diskNames(24)
	fails := func(only []string, how func(context.Context) error) func(*harness, *diskCalls) {
		return func(_ *harness, c *diskCalls) {
			c.do = func(ctx context.Context, disk string, call func() error) error {
				if slices.Contains(only, disk) {
					return how(ctx)
				}
				return call()
			}
		}
	}
	for name, tc := range map[string]struct {
		left  []string
		wrong func(*harness, *diskCalls)
		// ok: the host has nothing more to do about those that are left.
		ok bool
	}{
		"two hang": {left: []string{"d00", "d07"}, wrong: fails([]string{"d00", "d07"}, func(ctx context.Context) error {
			<-ctx.Done()
			return status.FromContextError(ctx.Err()).Err()
		})},
		"two are in use": {left: []string{"d00", "d23"}, wrong: fails([]string{"d00", "d23"}, func(context.Context) error {
			return status.Error(codes.Unavailable, "a guest uses it")
		})},
		"one cannot be written": {left: []string{"d00"}, wrong: func(h *harness, _ *diskCalls) {
			h.applyErr = func(obj runtime.ApplyConfiguration) error {
				if va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok && *va.Name == "web.d00" {
					return status.Error(codes.Unavailable, "injected")
				}
				return nil
			}
		}},
		"the copy of one is gone": {left: []string{"d00"}, ok: true, wrong: func(h *harness, _ *diskCalls) {
			var rest []client.Object
			for _, d := range disks[1:] {
				rest = append(rest, volumeGrant(d, connected, boundAt(1)))
			}
			h.apiserver(&testing.T{}, rest...)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			h, inst, c := migratedAway(t, disks)
			h.r.callTimeout = 2 * time.Second
			reader := h.r.reader
			tc.wrong(h, c)
			err := h.r.letGoVolumes(t.Context(), inst)
			if (err == nil) != tc.ok {
				t.Fatalf("letting go: %v, want an error: %v", err, !tc.ok)
			}
			for _, d := range tc.left {
				if st, _ := h.said(t, "web."+d, 1); st != nil {
					t.Errorf("%s: said %v", d, st)
				}
				if !tc.ok && !strings.Contains(err.Error(), "volume "+d) {
					t.Errorf("the error %q does not name %s", err, d)
				}
			}
			rest := without(disks, tc.left...)
			for _, d := range rest {
				h.wantSaid(t, d, 1, flushed, false)
			}
			c.calls()

			h.written(t, rest...)
			c.do, h.applyErr, h.r.reader = nil, nil, reader
			if err := h.r.letGoVolumes(t.Context(), inst); err != nil {
				t.Fatal(err)
			}
			c.wantCalls(t, tc.left...)
			for _, d := range tc.left {
				h.wantSaid(t, d, 1, flushed, false)
			}
		})
	}
}

// A disk whose plugin is away waits for the resync, as nothing tells when it is back. That
// is no reason to look late at another, whose device is only about to be closed.
func TestAPluginThatIsGoneDoesNotDelayTheOtherDisks(t *testing.T) {
	h, inst, c := migratedAway(t, []string{"d00", "d01"})
	id := "cv-web-d00.1"
	for _, e := range h.r.journal.entries {
		if e.Op == JournalStage && e.Key.Attachment == id {
			e.Key.Plugin = "away.ectobase.dev"
		}
	}
	c.do = func(context.Context, string, func() error) error {
		return status.Error(codes.Unavailable, "a guest uses it")
	}
	err := h.r.letGoVolumes(t.Context(), inst)
	if err == nil || strings.Count(err.Error(), "letting go of volume") != 2 {
		t.Fatalf("letting go: %v, want an error that names both disks", err)
	}
	if status.Code(err) != codes.Unavailable {
		t.Errorf("letting go: %v, want that of the disk in use to decide", err)
	}
	h.running(t, "d00", "d01")
	h.migrate(t, testEndpoint, fake.MigrationSucceeds)
	if _, err := h.reconcile(t); err == nil {
		t.Error("the pass is not repeated soon")
	}
}

// The computelet ends while disks are let go. The next one knows which plugin staged
// them, asks for all that nothing is said of yet, and gets the same word.
func TestARestartWhileDisksAreLetGo(t *testing.T) {
	disks := diskNames(24)
	h, inst, c := migratedAway(t, disks)
	crash := h.crashIn(t, c, "d05")
	if err := h.r.letGoVolumes(t.Context(), inst); err != nil {
		t.Fatal(err)
	}
	h.applied = nil // no word was written
	c = h.journalAt(t, crash.dir, crash.annotation, unstageMethod)
	if err := h.r.letGoVolumes(t.Context(), inst); err != nil {
		t.Fatal(err)
	}
	c.wantCalls(t, disks...)
	for _, d := range disks {
		h.wantSaid(t, d, 1, flushed, false)
	}
	if un := h.r.journal.Unresolved(); len(un) != 0 {
		t.Errorf("unresolved: %+v", un)
	}
}

// crashed is the journal as a computelet left it that ended in the middle of a pass.
type crashed struct{ dir, annotation string }

// crashIn copies the journal while the call for disk runs and the plugin has done it.
func (h *harness) crashIn(t *testing.T, c *diskCalls, disk string) *crashed {
	t.Helper()
	j := h.r.journal
	at := &crashed{dir: filepath.Join(t.TempDir(), "journal"), annotation: j.Annotation()}
	both := together(2) // so that at least one other is open too
	c.do = func(ctx context.Context, d string, call func() error) error {
		if err := both(ctx, d, call); err != nil || d != disk {
			return err
		}
		j.mu.Lock()
		defer j.mu.Unlock()
		return os.CopyFS(at.dir, os.DirFS(j.dir))
	}
	return at
}

// 24 slow disks are taken over in two rounds of calls: after the interface, and before
// the machine.
func TestManyDisksAreTakenOverAtOnce(t *testing.T) {
	disks := diskNames(24)
	h, c := takingOver(t, disks)
	c.do = together(16)
	h.reconcileOK(t)
	if c.most != 16 {
		t.Errorf("%d disks at the same time, want 16", c.most)
	}
	c.wantCalls(t, disks...)
	methods := h.calls.methods()
	iface, machine := slices.Index(methods, networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName), slices.Index(methods, promoteMachine)
	if iface < 0 || slices.Contains(methods[:iface], promoteVolume) || machine < 0 || slices.Contains(methods[machine:], promoteVolume) {
		t.Fatalf("calls %v, want the interface's Promote, then the volumes', then the machine's", methods)
	}
}

// Some disks are taken over, and others hang, are refused or lose their answer: the guest
// does not go on, and the journal says of each disk what is known of it. The next pass
// repeats all of them, and lets the guest go on.
func TestDisksThatArePartlyTakenOver(t *testing.T) {
	disks := diskNames(24)
	h, c := takingOver(t, disks)
	h.r.callTimeout = 2 * time.Second
	left := []string{"d00", "d03", "d20"}
	c.do = func(ctx context.Context, disk string, call func() error) error {
		switch disk {
		case "d00":
			<-ctx.Done()
			return status.FromContextError(ctx.Err()).Err()
		case "d03":
			return eristatus.ModeConflict("not now")
		case "d20":
			_ = call()
			return status.Error(codes.Unavailable, "the connection broke")
		}
		return call()
	}
	_, err := h.reconcile(t)
	if err == nil {
		t.Fatal("a pass that did not take over all disks succeeded")
	}
	for _, d := range left {
		if !strings.Contains(err.Error(), "promoting volume "+d) {
			t.Errorf("the error %q does not name %s", err, d)
		}
	}
	c.wantCalls(t, disks...)
	if n := h.calls.count(promoteMachine); n != 0 {
		t.Fatalf("%d machine Promote calls although disks are missing", n)
	}
	last, open := promotes(h.r.journal)
	if !slices.Equal(open, left) {
		t.Errorf("open in the journal: %v, want %v", open, left)
	}
	for _, d := range without(disks, left...) {
		if last[d] != JournalCompleted {
			t.Errorf("%s is %s in the journal, want %s", d, last[d], JournalCompleted)
		}
	}

	c.do = nil
	h.reconcileOK(t)
	c.wantCalls(t, disks...)
	if n := h.calls.count(promoteMachine); n != 1 {
		t.Errorf("%d machine Promote calls, want 1", n)
	}
	if _, open := promotes(h.r.journal); len(open) != 0 {
		t.Errorf("open in the journal after the repeat: %v", open)
	}
}

// The first disk that failed decides what the host does next, as if the others had not
// been asked. A final refusal is not hidden by a plugin that is away.
func TestTheFirstDiskThatFailedDecides(t *testing.T) {
	for name, tc := range map[string]struct {
		first, second error
		want          string
	}{
		"refused, then away": {eristatus.Fenced("injected"), errPluginUnavailable, runtimev1alpha1.ReasonSuperseded},
		"away, then refused": {errPluginUnavailable, eristatus.Fenced("injected"), runtimev1alpha1.ReasonPluginUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			h, c := takingOver(t, []string{"d00", "d01", "d02"})
			c.do = func(_ context.Context, disk string, call func() error) error {
				switch disk {
				case "d01":
					return tc.first
				case "d02":
					return tc.second
				}
				return call()
			}
			h.reconcileOK(t)
			if got := h.readyReason(); got != tc.want {
				t.Fatalf("Ready reason %q, want %s", got, tc.want)
			}
			if n := h.calls.count(promoteMachine); n != 0 {
				t.Fatalf("%d machine Promote calls although disks are missing", n)
			}
		})
	}
}

// The computelet ends while disks are taken over. The next one finds those Promotes open,
// and repeats all: the guest goes on once every disk is there.
func TestARestartWhileDisksAreTakenOver(t *testing.T) {
	disks := diskNames(24)
	h, c := takingOver(t, disks)
	crash := h.crashIn(t, c, "d05")
	// The machine is not reached before the end.
	h.calls.failWith(promoteMachine, status.Error(codes.Unavailable, "injected"))
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("the pass before the restart succeeded")
	}
	h.calls.failWith(promoteMachine, nil)

	c = h.journalAt(t, crash.dir, crash.annotation, promoteVolume)
	if _, open := promotes(h.r.journal); len(open) < 1 || !slices.Contains(open, "d05") {
		t.Fatalf("open in the journal after the restart: %v, want d05 at least", open)
	}
	before := h.calls.count(promoteMachine)
	h.reconcileOK(t)
	c.wantCalls(t, disks...)
	if n := h.calls.count(promoteMachine) - before; n != 1 {
		t.Errorf("%d machine Promote calls, want 1", n)
	}
	if _, open := promotes(h.r.journal); len(open) != 0 {
		t.Errorf("open in the journal after the repeat: %v", open)
	}
}
