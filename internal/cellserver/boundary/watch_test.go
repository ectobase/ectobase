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

// drain collects w's events until its channel closes or 2s pass.
func drain(t *testing.T, w watch.Interface) (events []watch.Event, closed bool) {
	t.Helper()
	timeout := time.After(2 * time.Second)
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

func start(t *testing.T, visible func(context.Context, runtime.Object) (bool, error)) (*watch.FakeWatcher, watch.Interface, *Revocations) {
	t.Helper()
	r := NewRevocations()
	r.SetFloor(1)
	in := watch.NewFakeWithChanSize(10, false)
	w, err := newBoundedWatch(context.Background(), "a", in, nil, r, visible)
	if err != nil {
		t.Fatal(err)
	}
	return in, w, r
}

func TestWatchForwardsVisibleAndSkipsInvisibleAdds(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	in, w, _ := start(t, func(_ context.Context, o runtime.Object) (bool, error) {
		return o.(*runtimeapi.NetworkAttachment).Name == "g", nil
	})
	in.Add(at("10", grant("a", owner)))
	other := grant("a", owner)
	other.Name = "not-mine"
	in.Add(at("11", other))
	in.Action(watch.Bookmark, &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "12"}})
	in.Stop()
	events, closed := drain(t, w)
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
		// The owner was rebound, but the graph has not seen it yet (delayed
		// informer): the predicate reads the owner from storage and the event
		// is withheld anyway.
		"modified, owner rebound (graph delayed)": {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) },
			func(context.Context, runtime.Object) (bool, error) { return false, nil }},
		"deleted (incl. the cacher's selector exit)": {func(in *watch.FakeWatcher) { in.Delete(at("20", grant("a", owner))) },
			func(context.Context, runtime.Object) (bool, error) { return true, nil }},
		"owner lookup fails": {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) },
			// The lookup fails for the change at RV 20 only: failing the
			// setup ADDED at RV 10 as well would end the watch there.
			func(_ context.Context, o runtime.Object) (bool, error) {
				if rvOf(o) == 20 {
					return false, errors.New("etcd unavailable")
				}
				return false, nil
			}},
	} {
		t.Run(name, func(t *testing.T) {
			in, w, r := start(t, tc.visible)
			in.Add(at("10", grant("a", owner))) // visible at first? only if tc.visible says so; irrelevant below
			tc.send(in)
			events, closed := drain(t, w)
			if !closed {
				t.Fatal("the watch stayed open")
			}
			for _, ev := range events {
				if ev.Type == watch.Deleted || ev.Object.(*runtimeapi.NetworkAttachment).ResourceVersion == "20" {
					t.Fatalf("withheld event delivered: %v", ev)
				}
			}
			if err := r.open("a", ref(uint64(19)), &stopper{}); err == nil {
				t.Fatal("a resume from before the withheld event opened")
			}
		})
	}
}

func TestWatchEndsOnAnExternalRevocation(t *testing.T) {
	_, w, r := start(t, func(context.Context, runtime.Object) (bool, error) { return true, nil })
	r.Revoke("a", 30) // the graph saw the owner rebound
	if _, closed := drain(t, w); !closed {
		t.Fatal("the watch stayed open after Revoke")
	}
}
