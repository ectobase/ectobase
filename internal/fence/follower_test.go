// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

func bound(host, rv string) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", ResourceVersion: rv}}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.HostReference{Name: host, UID: "host-uid", Generation: "x"}
	}
	return i
}

// leaving is a test source: an instance leaving a host revokes the host,
// as the cell's instance source does.
func leaving() Source {
	hosts := map[string]string{}
	hostOf := func(i *runtimeapi.MachineInstance) string {
		if i.Spec.HostRef == nil {
			return ""
		}
		return i.Spec.HostRef.Name
	}
	return Source{
		New:     func() runtime.Object { return &runtimeapi.MachineInstance{} },
		NewList: func() runtime.Object { return &runtimeapi.MachineInstanceList{} },
		Reset: func(list runtime.Object) error {
			clear(hosts)
			for _, i := range list.(*runtimeapi.MachineInstanceList).Items {
				hosts[i.Name] = hostOf(&i)
			}
			return nil
		},
		Apply: func(ev watch.Event) ([]Revocation, error) {
			i := ev.Object.(*runtimeapi.MachineInstance)
			old := hosts[i.Name]
			hosts[i.Name] = hostOf(i)
			if old != "" && old != hostOf(i) && ev.Type != watch.Deleted {
				return []Revocation{{Subject: old, Revision: ResourceVersion(i)}}, nil
			}
			return nil, nil
		},
	}
}

// follower is a follower of n sources on a new table.
func follower(n int) *Follower {
	f := NewFollower(newTestTable(), Hooks{})
	f.init(n)
	return f
}

// The follower applies an event's revocations before its progress, and a
// progress notification (a bookmark) advances the progress alone.
func TestFollowerAppliesRevocationsBeforeProgress(t *testing.T) {
	f := follower(1)
	src := leaving()
	if err := f.reset(0, src, &runtimeapi.MachineInstanceList{Items: []runtimeapi.MachineInstance{*bound("a", "5")}}, 10); err != nil {
		t.Fatal(err)
	}
	s := &stopper{start: 10}
	f.table.add("a", s)
	// A revocation of a at 20 must be in the table when a waiter released
	// by progress 20 looks.
	released := make(chan bool, 1)
	go func() {
		_ = f.table.WaitProgress(context.Background(), 20, 5*time.Second)
		released <- f.table.RevokedSince("a", 19)
	}()
	if err := f.apply(0, src, watch.Event{Type: watch.Modified, Object: bound("b", "20")}); err != nil {
		t.Fatal(err)
	}
	if !<-released {
		t.Fatal("progress 20 was visible before the revocation at 20")
	}
	if s.stopped != 1 || f.table.Progress() != 20 {
		t.Fatalf("stopped=%d progress=%d", s.stopped, f.table.Progress())
	}
	if err := f.apply(0, src, watch.Event{Type: watch.Bookmark, Object: bound("", "25")}); err != nil {
		t.Fatal(err)
	}
	if f.table.Progress() != 25 || f.table.RevokedSince("b", 20) {
		t.Fatalf("a bookmark: progress %d, b revoked %v", f.table.Progress(), f.table.RevokedSince("b", 20))
	}
}

// A reset starts over: every watch ends, nothing resumes from before the
// list, and the table is synced once every source has listed.
func TestFollowerReset(t *testing.T) {
	f := follower(1)
	src := leaving()
	if f.table.Synced() {
		t.Fatal("synced before a list")
	}
	if err := f.reset(0, src, &runtimeapi.MachineInstanceList{}, 10); err != nil {
		t.Fatal(err)
	}
	if !f.table.Synced() {
		t.Fatal("not synced after the list")
	}
	s := &stopper{start: 10}
	f.table.add("a", s)
	if err := f.reset(0, src, &runtimeapi.MachineInstanceList{Items: []runtimeapi.MachineInstance{*bound("a", "15")}}, 30); err != nil {
		t.Fatal(err)
	}
	if s.stopped != 1 || !f.table.RevokedSince("a", 29) || f.table.RevokedSince("a", 30) || f.table.Progress() != 30 {
		t.Fatalf("stopped=%d progress=%d", s.stopped, f.table.Progress())
	}
	if err := f.apply(0, src, watch.Event{Type: watch.Modified, Object: bound("b", "31")}); err != nil {
		t.Fatal(err)
	}
	if !f.table.RevokedSince("a", 30) {
		t.Fatal("the listed binding was not known after the reset")
	}
}

func TestFollowerFailsOnAnErrorEvent(t *testing.T) {
	f := follower(1)
	src := leaving()
	if err := f.reset(0, src, &runtimeapi.MachineInstanceList{}, 1); err != nil {
		t.Fatal(err)
	}
	if err := f.apply(0, src, watch.Event{Type: watch.Error, Object: &metav1.Status{Message: "compacted"}}); err == nil {
		t.Fatal("an error event did not end the revocation watch")
	}
}

// With several sources the table's progress is the least any source has
// applied, its floor the latest list of any, and it is synced and running
// only once every source is.
func TestFollowerOfSeveralSources(t *testing.T) {
	f := follower(2)
	a, b := leaving(), leaving()
	if err := f.reset(0, a, &runtimeapi.MachineInstanceList{}, 10); err != nil {
		t.Fatal(err)
	}
	if f.table.Synced() || f.table.Progress() != 0 {
		t.Fatalf("one source of two listed: synced %v, progress %d", f.table.Synced(), f.table.Progress())
	}
	if err := f.reset(1, b, &runtimeapi.MachineInstanceList{Items: []runtimeapi.MachineInstance{*bound("h", "3")}}, 12); err != nil {
		t.Fatal(err)
	}
	if !f.table.Synced() || f.table.Progress() != 10 || f.table.Decide("x", 11) != BelowFloor || f.table.Decide("x", 12) != Resume {
		t.Fatalf("both listed: synced %v, progress %d, floor decision %v", f.table.Synced(), f.table.Progress(), f.table.Decide("x", 11))
	}
	if err := f.apply(1, b, watch.Event{Type: watch.Modified, Object: bound("", "20")}); err != nil {
		t.Fatal(err)
	}
	if f.table.Progress() != 10 || !f.table.RevokedSince("h", 19) {
		t.Fatalf("b at 20, a at 10: progress %d, h revoked %v", f.table.Progress(), f.table.RevokedSince("h", 19))
	}
	if err := f.apply(0, a, watch.Event{Type: watch.Bookmark, Object: bound("", "25")}); err != nil {
		t.Fatal(err)
	}
	if f.table.Progress() != 20 {
		t.Fatalf("a at 25, b at 20: progress %d", f.table.Progress())
	}
	f.setRunning(0, true)
	if f.table.Healthy() == nil {
		t.Fatal("running while one source's watch is not")
	}
	f.setRunning(1, true)
	if err := f.table.Healthy(); err != nil {
		t.Fatal(err)
	}
}

// fakeRaw is the revocation watch's etcd: GetList answers a list at the
// next list's revision, and every Watch hands the test a fake watch.
type fakeRaw struct {
	storage.Interface
	listRV  atomic.Uint64
	lists   atomic.Int32
	watches chan *fakeWatch
}

type fakeWatch struct {
	from string
	*watch.FakeWatcher
}

func (f *fakeRaw) GetList(_ context.Context, _ string, _ storage.ListOptions, obj runtime.Object) error {
	f.lists.Add(1)
	l := obj.(*runtimeapi.MachineInstanceList)
	l.ResourceVersion = strconv.FormatUint(f.listRV.Load(), 10)
	l.Items = []runtimeapi.MachineInstance{*bound("a", "5")}
	return nil
}

func (f *fakeRaw) Watch(_ context.Context, _ string, o storage.ListOptions) (watch.Interface, error) {
	w := &fakeWatch{from: o.ResourceVersion, FakeWatcher: watch.NewFakeWithChanSize(10, false)}
	f.watches <- w
	return w, nil
}

func nextWatch(t *testing.T, f *fakeRaw) *fakeWatch {
	t.Helper()
	select {
	case w := <-f.watches:
		return w
	case <-time.After(5 * time.Second):
		t.Fatal("the revocation watch did not watch again")
		return nil
	}
}

// A failed revocation watch (an etcd leader change, a cancelled watch)
// watches on from its progress: no list, no new floor, no open watch
// ended, so no subject has to relist. Only a compaction lists again.
func TestRevocationWatchContinuesFromItsProgress(t *testing.T) {
	restore := restartDelay
	restartDelay = 10 * time.Millisecond
	defer func() { restartDelay = restore }()
	f := &fakeRaw{watches: make(chan *fakeWatch, 1)}
	f.listRV.Store(10)
	fol := follower(1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := leaving()
	src.Prefix = "/instances"
	go fol.run(ctx, 0, f, src)

	w := nextWatch(t, f)
	if w.from != "10" {
		t.Fatalf("the first watch starts at %s, want the list's 10", w.from)
	}
	open := &stopper{}
	fol.table.add("a", open)
	w.Modify(bound("a", "11"))
	w.Action(watch.Bookmark, bound("", "12"))
	waitFor(t, "progress 12", func() bool { return fol.table.Progress() == 12 })
	w.Error(&apierrors.NewInternalError(errors.New("etcdserver: no leader")).ErrStatus)

	w = nextWatch(t, f)
	if w.from != "12" || f.lists.Load() != 1 {
		t.Fatalf("after a leader change: watching from %s after %d lists, want 12 after 1", w.from, f.lists.Load())
	}
	if open.stopped != 0 || fol.table.Decide("a", 10) != Resume {
		t.Fatalf("a leader change ended watches (%d) or moved the floor (%v)", open.stopped, fol.table.Decide("a", 10))
	}
	w.Stop() // the watch channel closes (a cancelled watch)
	w = nextWatch(t, f)
	if w.from != "12" || f.lists.Load() != 1 || open.stopped != 0 {
		t.Fatalf("after a cancelled watch: from %s, %d lists, %d stopped", w.from, f.lists.Load(), open.stopped)
	}

	// A compaction: the history to continue from is gone.
	f.listRV.Store(30)
	w.Error(&apierrors.NewResourceExpired("The resourceVersion for the provided watch is too old.").ErrStatus)
	w = nextWatch(t, f)
	if w.from != "30" || f.lists.Load() != 2 || open.stopped != 1 || fol.table.Decide("a", 29) != BelowFloor {
		t.Fatalf("after a compaction: from %s, %d lists, %d stopped, %v", w.from, f.lists.Load(), open.stopped, fol.table.Decide("a", 29))
	}
}

// Two sources run at once: one relists after a compaction while the other
// keeps watching from its progress, and both apply events concurrently
// (run under -race).
func TestTwoSourcesRelistAndApplyConcurrently(t *testing.T) {
	restore := restartDelay
	restartDelay = 10 * time.Millisecond
	defer func() { restartDelay = restore }()
	ra, rb := &fakeRaw{watches: make(chan *fakeWatch, 1)}, &fakeRaw{watches: make(chan *fakeWatch, 1)}
	ra.listRV.Store(10)
	rb.listRV.Store(10)
	fol := follower(2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := leaving(), leaving()
	a.Prefix, b.Prefix = "/a", "/b"
	go fol.run(ctx, 0, ra, a)
	go fol.run(ctx, 1, rb, b)
	wa, wb := nextWatch(t, ra), nextWatch(t, rb)
	waitFor(t, "both synced", fol.table.Synced)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for rv := 11; rv < 60; rv++ {
			wb.Modify(bound("b", strconv.Itoa(rv)))
		}
		wb.Action(watch.Bookmark, bound("", "60"))
	}()
	for rv := 11; rv < 40; rv++ {
		wa.Modify(bound("a", strconv.Itoa(rv)))
	}
	<-done
	waitFor(t, "progress 39", func() bool { return fol.table.Progress() == 39 })

	// Source a's history is compacted: it lists again at 70, raising the
	// floor; source b watches on from its progress, without a list.
	ra.listRV.Store(70)
	wa.Error(&apierrors.NewResourceExpired("The resourceVersion for the provided watch is too old.").ErrStatus)
	wa = nextWatch(t, ra)
	if wa.from != "70" || ra.lists.Load() != 2 {
		t.Fatalf("a after a compaction: from %s after %d lists", wa.from, ra.lists.Load())
	}
	waitFor(t, "the floor at 70", func() bool { return fol.table.Decide("x", 69) == BelowFloor })
	wb.Error(&apierrors.NewInternalError(errors.New("etcdserver: no leader")).ErrStatus)
	wb = nextWatch(t, rb)
	if wb.from != "60" || rb.lists.Load() != 1 {
		t.Fatalf("b after a leader change: from %s after %d lists, want 60 after 1", wb.from, rb.lists.Load())
	}
	// Progress is the least of both: b at 60, a at 70.
	waitFor(t, "progress 60", func() bool { return fol.table.Progress() == 60 })
	wb.Action(watch.Bookmark, bound("", "80"))
	waitFor(t, "progress 70", func() bool { return fol.table.Progress() == 70 })
}

// currentRaw answers etcd's current revision, or fails.
type currentRaw struct {
	storage.Interface
	rv  uint64
	err error
}

func (c currentRaw) GetCurrentResourceVersion(context.Context) (uint64, error) { return c.rv, c.err }

// The health check reads every source's current revision: a source whose
// etcd is ahead of the follower's progress, or does not answer, makes it
// unhealthy even when the first source's does not.
func TestHealthCheckCoversEverySource(t *testing.T) {
	healthy := func(raws ...storage.Interface) error {
		f := follower(2)
		for i := range 2 {
			if err := f.reset(i, leaving(), &runtimeapi.MachineInstanceList{}, 10); err != nil {
				t.Fatal(err)
			}
			f.setRunning(i, true)
		}
		last := time.Now().Add(-time.Hour) // etcd silent long enough
		f.checkOnce(context.Background(), raws, 20*time.Millisecond, &last)
		return f.table.Healthy()
	}
	if err := healthy(currentRaw{rv: 10}, currentRaw{rv: 10}); err != nil {
		t.Fatalf("both at the progress: %v", err)
	}
	if err := healthy(currentRaw{rv: 10}, currentRaw{rv: 50}); err == nil {
		t.Fatal("the second source's etcd is ahead: healthy")
	}
	if err := healthy(currentRaw{rv: 10}, currentRaw{err: errors.New("unavailable")}); err == nil {
		t.Fatal("the second source's etcd does not answer: healthy")
	}
}
