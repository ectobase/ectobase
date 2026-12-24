// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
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

func show(context.Context, watch.EventType, runtime.Object) (Verdict, error) { return Show, nil }

// at20 judges the object at revision 20 v, everything else Show.
func at20(v Verdict, err error) Judge {
	return func(_ context.Context, _ watch.EventType, o runtime.Object) (Verdict, error) {
		if o.(*runtimeapi.NetworkAttachment).ResourceVersion == "20" {
			return v, err
		}
		return Show, nil
	}
}

// synced is a registry whose revocation watch has reached rv.
func synced(rv uint64) *Table {
	reg := newTestTable()
	reg.Advance(rv)
	reg.SetSynced()
	return reg
}

func start(t *testing.T, reg *Table, from uint64, j Judge) (*watch.FakeWatcher, watch.Interface) {
	t.Helper()
	in := watch.NewFakeWithChanSize(10, false)
	return in, NewWatch(context.Background(), "a", from, in, reg, j, WatchOpts{})
}

func TestWatchForwardsShownAndSkipsTheRest(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	in, w := start(t, synced(100), 1, at20(Skip, nil))
	in.Add(at("10", grant("a", owner)))
	in.Modify(at("20", grant("a", owner))) // the owner is gone: skipped, the watch stays
	in.Delete(at("21", grant("a", owner)))
	in.Action(watch.Bookmark, bookmark("22"))
	events, closed := drain(t, w, 500*time.Millisecond)
	if closed || len(events) != 3 || events[0].Type != watch.Added || events[1].Type != watch.Deleted || events[2].Type != watch.Bookmark {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
	w.Stop()
}

// An ADDED event that is not shown never reached the client's cache: it is
// skipped, withheld or not.
func TestWatchSkipsUnshownAdds(t *testing.T) {
	in, w := start(t, synced(100), 1, at20(Withhold, nil))
	in.Add(at("20", grant("a", instance("web.e1", "u1", "a"))))
	in.Add(at("21", grant("a", instance("web.e2", "u2", "a"))))
	events, closed := drain(t, w, 500*time.Millisecond)
	if closed || len(events) != 1 || ResourceVersion(events[0].Object) != 21 {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
	w.Stop()
}

// errorEvent returns the status of evs' last event if it is an Error.
func errorEvent(evs []watch.Event) *metav1.Status {
	if len(evs) == 0 || evs[len(evs)-1].Type != watch.Error {
		return nil
	}
	return evs[len(evs)-1].Object.(*metav1.Status)
}

// A withheld event or a failed decision ends the watch. After a revocation
// of its host since its start it ends silently: the client's resume is
// refused (410). Without one (an object that breaks the binding invariant,
// an owner that cannot be read) a resume would replay the same event into
// the same end, so the watch ends with an in-stream status the client does
// not resume from: 410 for a withheld object (it relists; the list leaves
// the object out), 500 for a failed decision (it backs off).
func TestWatchWithholdsAndTerminates(t *testing.T) {
	owner := instance("web.e1", "u1", "a")
	for name, tc := range map[string]struct {
		send    func(*watch.FakeWatcher)
		j       Judge
		revoked bool
		code    int32 // of the in-stream status; 0: none
	}{
		"modified, owner rebound":                   {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) }, at20(Withhold, nil), true, 0},
		"modified, withheld without a revocation":   {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) }, at20(Withhold, nil), false, http.StatusGone},
		"deleted, not the host's payload":           {func(in *watch.FakeWatcher) { in.Delete(at("20", grant("a", owner))) }, at20(Withhold, nil), false, http.StatusGone},
		"owner lookup fails":                        {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) }, at20(Show, errors.New("etcd unavailable")), false, http.StatusInternalServerError},
		"owner lookup fails after a revocation":     {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) }, at20(Show, errors.New("etcd unavailable")), true, 0},
		"added, owner lookup fails (no revocation)": {func(in *watch.FakeWatcher) { in.Add(at("20", grant("a", owner))) }, at20(Show, errors.New("etcd unavailable")), false, http.StatusInternalServerError},
		"modified, forbidden":                       {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) }, at20(Forbid, nil), false, http.StatusForbidden},
		"added, forbidden":                          {func(in *watch.FakeWatcher) { in.Add(at("20", grant("a", owner))) }, at20(Forbid, nil), false, http.StatusForbidden},
		"deleted, forbidden":                        {func(in *watch.FakeWatcher) { in.Delete(at("20", grant("a", owner))) }, at20(Forbid, nil), false, http.StatusForbidden},
		"forbidden after a revocation":              {func(in *watch.FakeWatcher) { in.Modify(at("20", grant("a", owner))) }, at20(Forbid, nil), true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			reg := synced(100)
			in, w := start(t, reg, 1, tc.j)
			in.Add(at("10", grant("a", owner)))
			first, ok := <-w.ResultChan()
			if !ok || ResourceVersion(first.Object) != 10 {
				t.Fatalf("first event %v", first)
			}
			if tc.revoked {
				// A revocation after the watch's start, recorded without
				// ending the watch here: the event at 20 meets it.
				reg.mu.Lock()
				reg.revoked["a"] = 15
				reg.mu.Unlock()
			}
			tc.send(in)
			rest, closed := drain(t, w, 2*time.Second)
			events := append([]watch.Event{first}, rest...)
			if !closed {
				t.Fatalf("still open: events=%v", events)
			}
			status := errorEvent(events)
			switch {
			case tc.code == 0 && (status != nil || len(events) != 1):
				t.Fatalf("after a revocation the watch ends silently: %v", events)
			case tc.code != 0 && (status == nil || status.Code != tc.code || len(events) != 2):
				t.Fatalf("want an in-stream %d, got %v", tc.code, events)
			case status != nil && strings.Contains(status.Message, "etcd"):
				t.Fatalf("the status discloses the cause: %q", status.Message)
			}
			if !in.IsStopped() {
				t.Fatal("the underlying watch was not stopped")
			}
			// Revocations come from the instance history only: a withheld
			// event records none.
			if !tc.revoked && reg.RevokedSince("a", 1) {
				t.Fatal("a withheld event was recorded as a revocation")
			}
		})
	}
}

// failClosed first waits for etcd's current revision: a decision that read
// an owner unbound at a revision the fence has not reached yet ends
// silently once the revocation is applied, not with an in-stream 410.
func TestWatchFailClosedWaitsForTheCurrentRevision(t *testing.T) {
	reg := synced(20)
	in := watch.NewFakeWithChanSize(10, false)
	w := NewWatch(context.Background(), "a", 1, in, reg, at20(Withhold, nil), WatchOpts{
		Current: func(context.Context) (uint64, error) { return 25, nil },
	})
	in.Modify(at("20", grant("a", instance("web.e1", "u1", "a"))))
	time.Sleep(200 * time.Millisecond) // waiting for 25
	reg.Revoke("b", 22)
	reg.mu.Lock()
	reg.revoked["a"] = 22 // as Revoke, without ending the watch here
	reg.mu.Unlock()
	reg.Advance(25)
	events, closed := drain(t, w, 2*time.Second)
	if !closed || errorEvent(events) != nil {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

// An event without a resourceVersion has no fence: the watch fails closed,
// never delivers it.
func TestWatchFailsClosedWithoutARevision(t *testing.T) {
	in, w := start(t, synced(100), 1, show)
	in.Modify(at("", grant("a", instance("web.e1", "u1", "a"))))
	events, closed := drain(t, w, 2*time.Second)
	status := errorEvent(events)
	if !closed || len(events) != 1 || status == nil || status.Code != http.StatusInternalServerError {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

// A panic deciding on an event ends that watch with a 500; the process
// lives on and other watches keep working.
func TestWatchSurvivesAPanic(t *testing.T) {
	reg := synced(100)
	panics := func(context.Context, watch.EventType, runtime.Object) (Verdict, error) { panic("a bug") }
	in, w := start(t, reg, 1, panics)
	in.Modify(at("20", grant("a", instance("web.e1", "u1", "a"))))
	events, closed := drain(t, w, 2*time.Second)
	if status := errorEvent(events); !closed || len(events) != 1 || status == nil || status.Code != http.StatusInternalServerError {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
	in2, w2 := start(t, reg, 1, show)
	in2.Modify(at("21", grant("a", instance("web.e1", "u1", "a"))))
	if events, closed := drain(t, w2, 300*time.Millisecond); closed || len(events) != 1 {
		t.Fatalf("another watch: closed=%v events=%v", closed, events)
	}
	w2.Stop()
}

// The fence (spec §10a.2 (i)): nothing at revision x, event or bookmark,
// leaves before the revocation watch has reached x.
func TestWatchWaitsForProgress(t *testing.T) {
	reg := synced(10)
	in, w := start(t, reg, 1, show)
	in.Action(watch.Bookmark, bookmark("15"))
	if events, closed := drain(t, w, 300*time.Millisecond); closed || len(events) != 0 {
		t.Fatalf("delivered ahead of the revocation watch: closed=%v events=%v", closed, events)
	}
	reg.Advance(15)
	events, closed := drain(t, w, time.Second)
	if closed || len(events) != 1 || ResourceVersion(events[0].Object) != 15 {
		t.Fatalf("after progress 15: closed=%v events=%v", closed, events)
	}
	w.Stop()
}

// A lagging replica that, catching up, finds a revocation before x ends the
// watch without delivering x (spec §10a.2 (i)).
func TestWatchNeverDeliversPastARevocation(t *testing.T) {
	reg := synced(10)
	in, w := start(t, reg, 10, show)
	in.Modify(at("15", grant("a", instance("web.e2", "u2", "a"))))
	in.Action(watch.Bookmark, bookmark("16"))
	time.Sleep(100 * time.Millisecond) // both wait at the fence
	reg.Revoke("b", 12)                // another host's: no matter
	reg.Revoke("a", 12)
	reg.Advance(16)
	events, closed := drain(t, w, time.Second)
	if !closed || len(events) != 0 {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

// One progress advance releases every delivery that waits for it.
func TestOneAdvanceReleasesEveryWaitingWatch(t *testing.T) {
	reg := synced(10)
	var ws []watch.Interface
	for range 50 {
		in, w := start(t, reg, 1, show)
		in.Action(watch.Bookmark, bookmark("15"))
		ws = append(ws, w)
	}
	time.Sleep(200 * time.Millisecond)
	reg.Advance(15)
	for i, w := range ws {
		if events, _ := drain(t, w, time.Second); len(events) != 1 {
			t.Fatalf("watch %d: %v", i, events)
		}
		w.Stop()
	}
}

// A watch registered after a revocation it started before ends at once,
// even with nothing to deliver.
func TestWatchRegisteredAfterARevocationEnds(t *testing.T) {
	reg := synced(20)
	reg.Revoke("a", 12)
	in, w := start(t, reg, 10, show)
	if _, closed := drain(t, w, time.Second); !closed || !in.IsStopped() {
		t.Fatal("the watch stayed open")
	}
}

// The fence is bounded: a watch whose revocation watch does not catch up
// ends (an ordinary disconnect) without delivering.
func TestWatchFenceTimesOut(t *testing.T) {
	if testing.Short() {
		t.Skip("waits fenceTimeout")
	}
	in, w := start(t, synced(10), 1, show)
	in.Action(watch.Bookmark, bookmark("15"))
	events, closed := drain(t, w, fenceTimeout+3*time.Second)
	if !closed || len(events) != 0 {
		t.Fatalf("closed=%v events=%v", closed, events)
	}
}

func TestWatchEndsOnARevocation(t *testing.T) {
	reg := synced(100)
	in := watch.NewRaceFreeFake() // drops what is sent after its Stop
	w := NewWatch(context.Background(), "a", 1, in, reg, show, WatchOpts{})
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

// A watch-list gives back its relist slot once its initial events end, or
// when it ends.
func TestWatchListGivesBackItsRelistSlot(t *testing.T) {
	reg := newTestTable(Limits{MaxRelists: 1})
	reg.Advance(100)
	reg.SetSynced()
	if err := reg.AcquireRelist("a"); err != nil {
		t.Fatal(err)
	}
	in := watch.NewFakeWithChanSize(10, false)
	w := NewWatch(context.Background(), "a", 1, in, reg, show, WatchOpts{Relist: func() { reg.ReleaseRelist("a") }})
	if reg.AcquireRelist("a") == nil {
		t.Fatal("a second relist got the only slot")
	}
	end := bookmark("50")
	end.Annotations = map[string]string{metav1.InitialEventsAnnotationKey: "true"}
	in.Action(watch.Bookmark, end)
	if events, _ := drain(t, w, 500*time.Millisecond); len(events) != 1 {
		t.Fatalf("events %v", events)
	}
	if err := reg.AcquireRelist("a"); err != nil {
		t.Fatal("the slot was not given back after the initial events")
	}
	reg.ReleaseRelist("a")
	w.Stop()
}

// A watch from "" or "0" is a relist too, with no end marker: it gives back
// its slot at its first event past its start, its first bookmark, or after
// legacyRelistHold, whichever comes first.
func TestLegacyWatchGivesBackItsRelistSlot(t *testing.T) {
	restore := legacyRelistHold
	legacyRelistHold = 500 * time.Millisecond
	defer func() { legacyRelistHold = restore }()
	for name, send := range map[string]func(*watch.FakeWatcher){
		"an event past its start": func(in *watch.FakeWatcher) {
			in.Add(at("40", grant("a", instance("web.e1", "u1", "a")))) // an initial event: keeps the slot
			in.Modify(at("60", grant("a", instance("web.e1", "u1", "a"))))
		},
		"a bookmark":       func(in *watch.FakeWatcher) { in.Action(watch.Bookmark, bookmark("50")) },
		"legacyRelistHold": func(*watch.FakeWatcher) {},
	} {
		t.Run(name, func(t *testing.T) {
			reg := newTestTable(Limits{MaxRelists: 1})
			reg.Advance(100)
			reg.SetSynced()
			if err := reg.AcquireRelist("a"); err != nil {
				t.Fatal(err)
			}
			in := watch.NewFakeWithChanSize(10, false)
			w := NewWatch(context.Background(), "a", 50, in, reg, show, WatchOpts{Relist: func() { reg.ReleaseRelist("a") }, Legacy: true})
			defer w.Stop()
			send(in)
			deadline := time.Now().Add(legacyRelistHold + time.Second)
			for reg.AcquireRelist("b") != nil {
				if time.Now().After(deadline) {
					t.Fatal("the slot was never given back")
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// TestSendAfterStopSendsNothing: once a watch is stopped, send never
// delivers, even to a reader that is ready (M5): select would otherwise
// pick between the two ready cases at random.
func TestSendAfterStopSendsNothing(t *testing.T) {
	reg := newTestTable()
	w := &fencedWatch{subject: "a", out: make(chan watch.Event, 1), done: make(chan struct{}), table: reg}
	reg.add("a", w)
	close(w.done)
	for range 100 {
		if w.send(watch.Event{Type: watch.Bookmark}) {
			t.Fatal("a stopped watch sent an event")
		}
	}
}

// instance and grant are the fixtures of the watch specs: a judge decides
// on grants of instances (the cell's hypervisor boundary).
func instance(name string, uid types.UID, host string) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: uid}}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.HostReference{Name: host, UID: "host-uid", Generation: "x"}
	}
	return i
}

func grant(label string, owner *runtimeapi.MachineInstance) *runtimeapi.NetworkAttachment {
	g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "g", Labels: map[string]string{runtimev1alpha1.LabelHost: label}}}
	if owner != nil {
		g.OwnerReferences = []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
			Name: owner.Name, UID: owner.UID, Controller: ptr.To(true)}}
	}
	return g
}
