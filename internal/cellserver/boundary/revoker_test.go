// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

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
		i.Spec.HostRef = &runtimeapi.LocalObjectReference{Name: host}
	}
	return i
}

// An instance leaving a host revokes that host at the event's revision; a
// deletion, a new binding or an unchanged one does not. Every event
// advances the progress, after its revocation.
func TestInstanceRevocations(t *testing.T) {
	for _, tt := range []struct {
		name    string
		before  string // the instance's host in the list
		event   watch.Event
		revoked bool
	}{
		{"added", "", watch.Event{Type: watch.Added, Object: bound("a", "20")}, false},
		{"unchanged binding", "a", watch.Event{Type: watch.Modified, Object: bound("a", "20")}, false},
		{"bound to a", "", watch.Event{Type: watch.Modified, Object: bound("a", "20")}, false},
		{"rebound away from a", "a", watch.Event{Type: watch.Modified, Object: bound("b", "20")}, true},
		{"unbound from a", "a", watch.Event{Type: watch.Modified, Object: bound("", "20")}, true},
		{"deleted while bound to a", "a", watch.Event{Type: watch.Deleted, Object: bound("a", "20")}, false},
		{"a progress notification", "a", watch.Event{Type: watch.Bookmark, Object: bound("", "20")}, false},
	} {
		reg := NewWatches()
		r := &instanceRevocations{reg: reg}
		var items []runtimeapi.MachineInstance
		if tt.before != "" {
			items = append(items, *bound(tt.before, "5"))
		}
		r.reset(items, 10)
		s := &stopper{}
		reg.add("a", s)
		if err := r.apply(tt.event); err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		if got := s.stopped == 1; got != tt.revoked {
			t.Errorf("%s: watch ended=%v, want %v", tt.name, got, tt.revoked)
		}
		if got := reg.RevokedSince("a", 19); got != tt.revoked {
			t.Errorf("%s: revoked at 20=%v, want %v", tt.name, got, tt.revoked)
		}
		if reg.Progress() != 20 {
			t.Errorf("%s: progress %d, want 20", tt.name, reg.Progress())
		}
	}
}

// A restart of the revocation watch starts over: every watch ends, and
// nothing resumes from before the new list.
func TestInstanceRevocationsReset(t *testing.T) {
	reg := NewWatches()
	r := &instanceRevocations{reg: reg}
	r.reset(nil, 10)
	s := &stopper{}
	reg.add("a", s)
	r.reset([]runtimeapi.MachineInstance{*bound("a", "15")}, 30)
	if s.stopped != 1 || !reg.RevokedSince("a", 29) || reg.RevokedSince("a", 30) || reg.Progress() != 30 {
		t.Fatalf("stopped=%d progress=%d", s.stopped, reg.Progress())
	}
	if err := r.apply(watch.Event{Type: watch.Modified, Object: bound("b", "31")}); err != nil {
		t.Fatal(err)
	}
	if !reg.RevokedSince("a", 30) {
		t.Fatal("the listed binding was not known after the reset")
	}
}

func TestInstanceRevocationsFailOnAnErrorEvent(t *testing.T) {
	r := &instanceRevocations{reg: NewWatches()}
	r.reset(nil, 1)
	if err := r.apply(watch.Event{Type: watch.Error, Object: &metav1.Status{Message: "compacted"}}); err == nil {
		t.Fatal("an error event did not end the revocation watch")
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
// ended, so no host has to relist. Only a compaction lists again.
func TestRevocationWatchContinuesFromItsProgress(t *testing.T) {
	restore := restartDelay
	restartDelay = 10 * time.Millisecond
	defer func() { restartDelay = restore }()
	f := &fakeRaw{watches: make(chan *fakeWatch, 1)}
	f.listRV.Store(10)
	b := &Boundary{Watches: NewWatches()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.runRevocations(ctx, f, "/instances")

	w := nextWatch(t, f)
	if w.from != "10" {
		t.Fatalf("the first watch starts at %s, want the list's 10", w.from)
	}
	open := &stopper{}
	b.Watches.add("a", open)
	w.Modify(bound("a", "11"))
	w.Action(watch.Bookmark, bound("", "12"))
	waitFor(t, "progress 12", func() bool { return b.Watches.Progress() == 12 })
	w.Error(&apierrors.NewInternalError(errors.New("etcdserver: no leader")).ErrStatus)

	w = nextWatch(t, f)
	if w.from != "12" || f.lists.Load() != 1 {
		t.Fatalf("after a leader change: watching from %s after %d lists, want 12 after 1", w.from, f.lists.Load())
	}
	if open.stopped != 0 || b.Watches.Decide("a", 10) != Resume {
		t.Fatalf("a leader change ended watches (%d) or moved the floor (%v)", open.stopped, b.Watches.Decide("a", 10))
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
	if w.from != "30" || f.lists.Load() != 2 || open.stopped != 1 || b.Watches.Decide("a", 29) != BelowFloor {
		t.Fatalf("after a compaction: from %s, %d lists, %d stopped, %v", w.from, f.lists.Load(), open.stopped, b.Watches.Decide("a", 29))
	}
}
