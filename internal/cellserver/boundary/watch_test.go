// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

func at(rv string, g *runtimeapi.NetworkAttachment) *runtimeapi.NetworkAttachment {
	g = g.DeepCopy()
	g.ResourceVersion = rv
	return g
}

func bookmark(rv string) *runtimeapi.NetworkAttachment {
	return &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{ResourceVersion: rv}}
}

// drain collects w's events until its channel closes or wait passes.
func drain(t *testing.T, w watch.Interface, wait time.Duration) (events []watch.Event, closed bool) {
	t.Helper()
	timeout := time.After(wait)
	for {
		select {
		case ev, ok := <-w.ResultChan():
			if !ok {
				return events, true
			}
			events = append(events, ev)
		case <-timeout:
			return events, false
		}
	}
}

func allow(context.Context, runtime.Object) (bool, error) { return true, nil }

// synced is a registry whose revocation watch has reached rv.
func synced(rv uint64) *Watches {
	reg := NewWatches()
	reg.Advance(rv)
	reg.SetSynced()
	return reg
}

func start(t *testing.T, reg *Watches, from uint64, visible, deleted predicate) (*watch.FakeWatcher, watch.Interface) {
	t.Helper()
	in := watch.NewFakeWithChanSize(10, false)
	return in, newBoundedWatch(context.Background(), "a", from, in, reg, visible, deleted)
}

func TestWatchForwardsVisibleAndSkipsInvisibleAdds(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	in, w := start(t, synced(100), 1, func(_ context.Context, o runtime.Object) (bool, error) {
		return o.(*runtimeapi.NetworkAttachment).Name == "g", nil
	}, allow)
	in.Add(at("10", grant("a", owner)))
	other := grant("a", owner)
	other.Name = "not-mine"
	in.Add(at("11", other))
	in.Action(watch.Bookmark, bookmark("12"))
	in.Stop()
	events, closed := drain(t, w, 2*time.Second)
	if !closed || len(events) != 2 || events[0].Type != watch.Added || events[1].Type != watch.Bookmark {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

// A genuine deletion whose final state passes the predicate is forwarded,
// and the watch stays open (spec §10a.2): a deletion is no revocation.
func TestWatchForwardsGenuineDeletions(t *testing.T) {
	reg := synced(100)
	in, w := start(t, reg, 1, allow, allow)
	in.Add(at("10", grant("a", instance("web.e1", "u1", "a"))))
	in.Delete(at("11", grant("a", instance("web.e1", "u1", "a"))))
	events, closed := drain(t, w, 500*time.Millisecond)
	if closed || len(events) != 2 || events[1].Type != watch.Deleted {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
	if reg.RevokedSince("a", 1) {
		t.Fatal("a forwarded deletion revoked the host")
	}
	w.Stop()
}

func TestWatchWithholdsAndTerminates(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	not20 := func(_ context.Context, o runtime.Object) (bool, error) {
		return o.(*runtimeapi.NetworkAttachment).ResourceVersion != "20", nil
	}
	for name, tc := range map[string]struct {
		send             func(*watch.FakeWatcher)
		visible, deleted predicate
	}{
		// The owner was rebound: the predicate reads the owner from storage
		// and the event is withheld.
		"modified, owner rebound": {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) }, not20, allow},
		// The cacher's selector exit, or a deletion whose final state the
		// host never had.
		"deleted, not a genuine deletion of the host's": {func(in *watch.FakeWatcher) { in.Delete(at("20", grant("a", owner))) }, allow, not20},
		"owner lookup fails": {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) },
			func(_ context.Context, o runtime.Object) (bool, error) {
				if o.(*runtimeapi.NetworkAttachment).ResourceVersion == "20" {
					return false, errors.New("etcd unavailable")
				}
				return true, nil
			}, allow},
		"deletion's owner lookup fails": {func(in *watch.FakeWatcher) { in.Delete(at("20", grant("a", owner))) }, allow,
			func(context.Context, runtime.Object) (bool, error) { return false, errors.New("etcd unavailable") }},
	} {
		t.Run(name, func(t *testing.T) {
			reg := synced(100)
			in, w := start(t, reg, 1, tc.visible, tc.deleted)
			in.Add(at("10", grant("a", owner)))
			tc.send(in)
			events, closed := drain(t, w, 2*time.Second)
			if !closed {
				t.Fatal("the watch stayed open")
			}
			for _, ev := range events {
				if ev.Object.(*runtimeapi.NetworkAttachment).ResourceVersion == "20" {
					t.Fatalf("withheld event delivered: %v", ev)
				}
			}
			if !in.IsStopped() {
				t.Fatal("the underlying watch was not stopped")
			}
			// A withheld event is a revocation at its revision: a resume from
			// before it is refused (no replay loop), one from it is not.
			if !reg.RevokedSince("a", 19) || reg.RevokedSince("a", 20) {
				t.Fatal("the withheld event was not recorded as a revocation at 20")
			}
		})
	}
}

// The fence (spec §10a.2 (i)): nothing at revision x, event or bookmark,
// leaves before the revocation watch has reached x.
func TestWatchWaitsForProgress(t *testing.T) {
	reg := synced(10)
	in, w := start(t, reg, 1, allow, allow)
	in.Action(watch.Bookmark, bookmark("15"))
	if events, closed := drain(t, w, 300*time.Millisecond); closed || len(events) != 0 {
		t.Fatalf("delivered ahead of the revocation watch: closed=%v events=%v", closed, events)
	}
	reg.Advance(15)
	events, closed := drain(t, w, time.Second)
	if closed || len(events) != 1 || rvOf(events[0].Object) != 15 {
		t.Fatalf("after progress 15: closed=%v events=%v", closed, events)
	}
	w.Stop()
}

// A revocation the revocation watch applies at or before x, after the
// watch's start, ends the watch before it delivers x: a bookmark is never
// delivered past a revocation (the two-replica case of spec §10a.2).
func TestWatchNeverDeliversPastARevocation(t *testing.T) {
	reg := synced(10)
	in, w := start(t, reg, 10, allow, allow)
	in.Action(watch.Bookmark, bookmark("15"))
	time.Sleep(100 * time.Millisecond) // the bookmark waits at the fence
	reg.Revoke("b", 12)                // another host's: no matter
	reg.Revoke("a", 12)
	reg.Advance(15)
	events, closed := drain(t, w, time.Second)
	if !closed || len(events) != 0 {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

// The fence is bounded: a watch whose revocation watch does not catch up
// ends (fail closed). The test shortens nothing: it checks that the watch
// does not deliver while it waits, and ends when the registry's progress
// never comes, within fenceTimeout plus a margin.
func TestWatchFenceTimesOut(t *testing.T) {
	if testing.Short() {
		t.Skip("waits fenceTimeout")
	}
	in, w := start(t, synced(10), 1, allow, allow)
	in.Action(watch.Bookmark, bookmark("15"))
	events, closed := drain(t, w, fenceTimeout+3*time.Second)
	if !closed || len(events) != 0 {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

func TestWatchOwnerReadErrorSendsNothing(t *testing.T) {
	in, w := start(t, synced(100), 1, func(context.Context, runtime.Object) (bool, error) {
		return false, errors.New("etcd unavailable")
	}, allow)
	in.Add(at("10", grant("a", instance("web.e1", "u1", "a"))))
	events, closed := drain(t, w, 2*time.Second)
	if !closed || len(events) != 0 {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

func TestWatchEndsOnARevocation(t *testing.T) {
	reg := synced(100)
	in := watch.NewRaceFreeFake() // drops what is sent after its Stop
	w := newBoundedWatch(context.Background(), "a", 1, in, reg, allow, allow)
	reg.Revoke("a", 50)
	in.Add(at("10", grant("a", instance("web.e1", "u1", "a"))))
	events, closed := drain(t, w, 2*time.Second)
	if !closed || len(events) != 0 {
		t.Fatalf("after Revoke: closed=%v events=%v", closed, events)
	}
	if !in.IsStopped() {
		t.Fatal("the underlying watch was not stopped")
	}
}

// TestSendAfterStopSendsNothing: once a watch is stopped, send never
// delivers, even to a reader that is ready (M5): select would otherwise
// pick between the two ready cases at random.
func TestSendAfterStopSendsNothing(t *testing.T) {
	reg := NewWatches()
	w := &boundedWatch{host: "a", out: make(chan watch.Event, 1), done: make(chan struct{}), reg: reg}
	reg.add("a", w)
	close(w.done)
	for range 100 {
		if w.send(watch.Event{Type: watch.Bookmark}) {
			t.Fatal("a stopped watch sent an event")
		}
	}
}

// A watch registered after a revocation it started before ends at once,
// even with nothing to deliver.
func TestWatchRegisteredAfterARevocationEnds(t *testing.T) {
	reg := synced(20)
	reg.Revoke("a", 12)
	in, w := start(t, reg, 10, allow, allow)
	if _, closed := drain(t, w, time.Second); !closed || !in.IsStopped() {
		t.Fatal("the watch stayed open")
	}
}
