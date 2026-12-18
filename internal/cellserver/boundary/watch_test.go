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

func start(t *testing.T, reg *Watches, visible func(context.Context, runtime.Object) (bool, error)) (*watch.FakeWatcher, watch.Interface) {
	t.Helper()
	in := watch.NewFakeWithChanSize(10, false)
	return in, newBoundedWatch(context.Background(), "a", in, reg, visible)
}

func TestWatchForwardsVisibleAndSkipsInvisibleAdds(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	in, w := start(t, NewWatches(), func(_ context.Context, o runtime.Object) (bool, error) {
		return o.(*runtimeapi.NetworkAttachment).Name == "g", nil
	})
	in.Add(at("10", grant("a", owner)))
	other := grant("a", owner)
	other.Name = "not-mine"
	in.Add(at("11", other))
	in.Action(watch.Bookmark, &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "12"}})
	in.Stop()
	events, closed := drain(t, w, 2*time.Second)
	if !closed || len(events) != 2 || events[0].Type != watch.Added || events[1].Type != watch.Bookmark {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

func TestWatchWithholdsAndTerminates(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	for name, tc := range map[string]struct {
		send    func(*watch.FakeWatcher)
		visible func(context.Context, runtime.Object) (bool, error)
	}{
		// The owner was rebound, but the revocation has not come yet
		// (delayed informer): the predicate reads the owner from storage
		// and the event is withheld anyway.
		"modified, owner rebound (revocation delayed)": {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) },
			func(_ context.Context, o runtime.Object) (bool, error) {
				return o.(*runtimeapi.NetworkAttachment).ResourceVersion != "20", nil
			}},
		"deleted (incl. the cacher's selector exit)": {func(in *watch.FakeWatcher) { in.Delete(at("20", grant("a", owner))) },
			func(context.Context, runtime.Object) (bool, error) { return true, nil }},
		"owner lookup fails": {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) },
			func(_ context.Context, o runtime.Object) (bool, error) {
				if o.(*runtimeapi.NetworkAttachment).ResourceVersion == "20" {
					return false, errors.New("etcd unavailable")
				}
				return true, nil
			}},
	} {
		t.Run(name, func(t *testing.T) {
			in, w := start(t, NewWatches(), tc.visible)
			in.Add(at("10", grant("a", owner)))
			tc.send(in)
			events, closed := drain(t, w, 2*time.Second)
			if !closed {
				t.Fatal("the watch stayed open")
			}
			for _, ev := range events {
				if ev.Type == watch.Deleted || ev.Object.(*runtimeapi.NetworkAttachment).ResourceVersion == "20" {
					t.Fatalf("withheld event delivered: %v", ev)
				}
			}
			if !in.IsStopped() {
				t.Fatal("the underlying watch was not stopped")
			}
		})
	}
}

// TestWatchWithheldEndsOnlyItsOwnWatch: a withheld event ends its own watch;
// the host's other watches stay open (spec §10a.2: only the instance
// informer revokes a host's watches).
func TestWatchWithheldEndsOnlyItsOwnWatch(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	reg := NewWatches()
	visible := func(_ context.Context, o runtime.Object) (bool, error) {
		return o.(*runtimeapi.NetworkAttachment).ResourceVersion != "20", nil
	}
	in1, w1 := start(t, reg, visible)
	in2, w2 := start(t, reg, visible)
	in1.Modify(at("20", grant("a", owner)))
	if _, closed := drain(t, w1, 2*time.Second); !closed {
		t.Fatal("the watch with the withheld event stayed open")
	}
	in2.Add(at("21", grant("a", owner)))
	events, closed := drain(t, w2, 500*time.Millisecond)
	if closed || len(events) != 1 || events[0].Type != watch.Added {
		t.Fatalf("the other watch: closed=%v events=%v", closed, events)
	}
	w2.Stop()
}

func TestWatchOwnerReadErrorSendsNothing(t *testing.T) {
	in, w := start(t, NewWatches(), func(context.Context, runtime.Object) (bool, error) {
		return false, errors.New("etcd unavailable")
	})
	in.Add(at("10", grant("a", instance("web.e1", "u1", "a"))))
	events, closed := drain(t, w, 2*time.Second)
	if !closed || len(events) != 0 {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

func TestWatchEndsOnARevocation(t *testing.T) {
	reg := NewWatches()
	in := watch.NewRaceFreeFake() // drops what is sent after its Stop
	w := newBoundedWatch(context.Background(), "a", in, reg, func(context.Context, runtime.Object) (bool, error) { return true, nil })
	reg.Revoke("a")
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
