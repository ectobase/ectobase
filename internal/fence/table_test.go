// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"testing"
	"time"
)

type stopper struct {
	stopped int
	start   uint64
}

func (s *stopper) stop(string) { s.stopped++ }

func (s *stopper) from() uint64 { return s.start }

func TestWatches(t *testing.T) {
	w := newTestTable()
	if w.Synced() {
		t.Fatal("synced before SetSynced")
	}
	w.SetSynced()
	if !w.Synced() {
		t.Fatal("not synced after SetSynced")
	}

	a1, a2, b := &stopper{}, &stopper{}, &stopper{}
	w.add("a", a1)
	w.add("a", a2)
	w.add("b", b)
	if !w.registered("a", a1) || !w.registered("b", b) {
		t.Fatal("an added watch is not registered")
	}
	w.Revoke("a", 10)
	if a1.stopped != 1 || a2.stopped != 1 || b.stopped != 0 {
		t.Fatalf("stopped a1=%d a2=%d b=%d", a1.stopped, a2.stopped, b.stopped)
	}
	if w.registered("a", a1) || w.registered("a", a2) {
		t.Fatal("a revoked watch is still registered")
	}
	if !w.registered("b", b) {
		t.Fatal("another host's watch was revoked")
	}
	w.Revoke("a", 5) // nothing open: nothing stopped twice; the table keeps 10
	if a1.stopped != 1 {
		t.Fatalf("a1 stopped %d times", a1.stopped)
	}
	w.remove("b", b)
	if w.registered("b", b) {
		t.Fatal("a removed watch is still registered")
	}
}

// A resume (or a watch started) at rv is revoked iff its host has a
// revocation after rv, or rv is below the floor.
func TestRevokedSince(t *testing.T) {
	w := newTestTable()
	w.RevokeAll(5) // the revocation watch started at 5
	w.Revoke("a", 10)
	for _, tt := range []struct {
		host string
		rv   uint64
		want bool
	}{
		{"a", 9, true},   // revoked at 10, after 9
		{"a", 10, false}, // the client saw 10: it relisted after the revocation
		{"a", 11, false},
		{"b", 6, false}, // another host's revocation is not b's
		{"b", 4, true},  // below the floor: unknown
		{"a", 4, true},
	} {
		if got := w.RevokedSince(tt.host, tt.rv); got != tt.want {
			t.Errorf("RevokedSince(%s, %d) = %v, want %v", tt.host, tt.rv, got, tt.want)
		}
	}
}

func TestRevokeAllEndsEveryWatch(t *testing.T) {
	w := newTestTable()
	a, b := &stopper{}, &stopper{}
	w.add("a", a)
	w.add("b", b)
	w.RevokeAll(20)
	if a.stopped != 1 || b.stopped != 1 || w.registered("a", a) || w.registered("b", b) {
		t.Fatalf("a=%d b=%d", a.stopped, b.stopped)
	}
	if !w.RevokedSince("c", 19) || w.RevokedSince("c", 20) {
		t.Fatal("the floor is not 20")
	}
}

// WaitProgress returns once progress reaches rv, asks for progress
// notifications while it waits, and fails at its timeout.
func TestWaitProgress(t *testing.T) {
	w := newTestTable()
	w.Advance(10)
	if err := w.WaitProgress(context.Background(), 10, time.Second); err != nil {
		t.Fatalf("progress already at 10: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- w.WaitProgress(context.Background(), 12, 5*time.Second) }()
	select {
	case <-w.Kicks():
	case <-time.After(2 * time.Second):
		t.Fatal("a waiter asked for no progress notification")
	}
	w.Advance(11)
	select {
	case err := <-done:
		t.Fatalf("returned at progress 11 for 12: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	w.Advance(12)
	if err := <-done; err != nil {
		t.Fatalf("at progress 12: %v", err)
	}
	if w.Progress() != 12 {
		t.Fatalf("progress %d", w.Progress())
	}
	w.Advance(3) // never backwards
	if w.Progress() != 12 {
		t.Fatalf("progress went back to %d", w.Progress())
	}

	start := time.Now()
	if err := w.WaitProgress(context.Background(), 99, 300*time.Millisecond); err == nil {
		t.Fatal("WaitProgress returned without progress")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("WaitProgress ignored its timeout")
	}
}

// Decide tells a known revocation from history below the floor (both 410)
// and a resume.
func TestDecide(t *testing.T) {
	w := newTestTable()
	w.RevokeAll(5)
	w.Revoke("a", 10)
	for _, tt := range []struct {
		host string
		rv   uint64
		want Decision
	}{{"a", 9, Revoked}, {"a", 10, Resume}, {"b", 4, BelowFloor}, {"b", 5, Resume}} {
		if got := w.Decide(tt.host, tt.rv); got != tt.want {
			t.Errorf("Decide(%s, %d) = %v, want %v", tt.host, tt.rv, got, tt.want)
		}
	}
}

// DecideResume refuses a resume from after etcd's current revision: the
// classification is at current, and a revocation in (current, rv] would
// not end a watch whose view starts at rv.
func TestDecideResume(t *testing.T) {
	w := newTestTable()
	w.RevokeAll(5)
	w.Revoke("a", 10)
	for _, tt := range []struct {
		host        string
		rv, current uint64
		want        Decision
	}{{"a", 9, 20, Revoked}, {"a", 10, 20, Resume}, {"a", 20, 20, Resume}, {"a", 21, 20, Future}, {"b", 4, 20, BelowFloor}, {"b", 30, 20, Future}} {
		if got := w.DecideResume(tt.host, tt.rv, tt.current); got != tt.want {
			t.Errorf("DecideResume(%s, %d, %d) = %v, want %v", tt.host, tt.rv, tt.current, got, tt.want)
		}
	}
}

// waiters is the number of requests waiting for w's progress.
func waiters(w *Table) int { w.mu.Lock(); defer w.mu.Unlock(); return len(w.waiting) }

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The requests waiting for progress are bounded, the fence waits of open
// watches included: they are never refused, but they count, so a resume or
// a new watch beyond the bound is refused (429).
func TestWaitProgressBoundedQueue(t *testing.T) {
	w := newTestTable(Limits{MaxWaiters: 2})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.WaitProgress(ctx, 10, time.Minute) }()        // an open watch's fence
	go func() { _ = w.WaitProgressBounded(ctx, 10, time.Minute) }() // a resume
	waitFor(t, "two waiters", func() bool { return waiters(w) == 2 })
	if err := w.WaitProgressBounded(ctx, 10, time.Minute); err != ErrQueueFull {
		t.Fatalf("a resume beyond the bound: %v, want ErrQueueFull", err)
	}
	if err := w.AcquireWatch("a", "networkattachments"); err != ErrQueueFull {
		t.Fatalf("a new watch beyond the bound: %v, want ErrQueueFull", err)
	}
	go func() { _ = w.WaitProgress(ctx, 10, time.Minute) }() // a fence: never refused
	waitFor(t, "the fence to wait", func() bool { return waiters(w) == 3 })
	cancel() // abandoned requests leave the queue
	waitFor(t, "the queue to empty", func() bool { return waiters(w) == 0 })
}

// One host holds at most its share of the relist slots, and every host
// together at most MaxRelists.
func TestRelistSlots(t *testing.T) {
	w := newTestTable(Limits{MaxRelists: 3, MaxRelistsPerHost: 2})
	for range 2 {
		if err := w.AcquireRelist("a"); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.AcquireRelist("a"); err != errSubjectRelists {
		t.Fatalf("a's third relist: %v, want errSubjectRelists", err)
	}
	if err := w.AcquireRelist("b"); err != nil {
		t.Fatalf("b's first relist: %v", err)
	}
	if err := w.AcquireRelist("c"); err != errRelists {
		t.Fatalf("c's relist beyond MaxRelists: %v, want errRelists", err)
	}
	w.ReleaseRelist("a")
	if err := w.AcquireRelist("c"); err != nil {
		t.Fatalf("c's relist after a released one: %v", err)
	}
}

// A host has at most MaxWatchesPerHost watches of one resource open; other
// resources and other hosts have their own.
func TestWatchSlotsPerHost(t *testing.T) {
	w := newTestTable(Limits{MaxWatchesPerHost: 2})
	for range 2 {
		if err := w.AcquireWatch("a", "networkattachments"); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.AcquireWatch("a", "networkattachments"); err != errSubjectWatches {
		t.Fatalf("a third watch: %v, want errSubjectWatches", err)
	}
	if err := w.AcquireWatch("a", "machineinstances"); err != nil {
		t.Fatalf("another resource: %v", err)
	}
	if err := w.AcquireWatch("b", "networkattachments"); err != nil {
		t.Fatalf("another host: %v", err)
	}
	w.ReleaseWatch("a", "networkattachments")
	if err := w.AcquireWatch("a", "networkattachments"); err != nil {
		t.Fatalf("after one ended: %v", err)
	}
}

// A replica degraded ends every open watch (counted as unready), once.
func TestSetDegradedEndsEveryWatch(t *testing.T) {
	w := newTestTable()
	a, b := &stopper{}, &stopper{}
	w.add("a", a)
	w.add("b", b)
	w.SetDegraded(true)
	if a.stopped != 1 || b.stopped != 1 || !w.Degraded() {
		t.Fatalf("a=%d b=%d degraded=%v", a.stopped, b.stopped, w.Degraded())
	}
	c := &stopper{}
	w.add("c", c)
	w.SetDegraded(true) // still degraded: no new ending
	if c.stopped != 0 {
		t.Fatal("a watch opened while degraded was ended again")
	}
	w.SetDegraded(false)
	if w.Degraded() {
		t.Fatal("still degraded")
	}
}

func TestHealthy(t *testing.T) {
	w := newTestTable()
	if w.Healthy() == nil {
		t.Fatal("healthy before the revocation watch synced")
	}
	w.SetSynced()
	if w.Healthy() == nil {
		t.Fatal("healthy while the revocation watch is not running")
	}
	w.SetRunning(true)
	if err := w.Healthy(); err != nil {
		t.Fatal(err)
	}
	w.SetHealth(errors.New("behind"))
	if w.Healthy() == nil {
		t.Fatal("healthy while behind")
	}
	w.SetHealth(nil)
	if err := w.Healthy(); err != nil {
		t.Fatal(err)
	}
}

// A revocation at rv ends the watches whose view starts before rv only: a
// watch that starts at rv or later (a watch-list a late replica opened
// after the change) already shows it.
func TestRevokeEndsOnlyWatchesStartedBefore(t *testing.T) {
	w := newTestTable()
	before, at, after := &stopper{start: 9}, &stopper{start: 10}, &stopper{start: 11}
	for _, s := range []*stopper{before, at, after} {
		w.add("a", s)
	}
	w.Revoke("a", 10)
	if before.stopped != 1 || at.stopped != 0 || after.stopped != 0 {
		t.Fatalf("before=%d at=%d after=%d", before.stopped, at.stopped, after.stopped)
	}
	if w.registered("a", before) || !w.registered("a", at) || !w.registered("a", after) {
		t.Fatal("registrations do not match")
	}
}

// testMetrics are the metrics of the package's unit tests.
var testMetrics = NewMetrics("ectobase_fence_test")

// newTestTable is NewTable with the test metrics.
func newTestTable(limits ...Limits) *Table { return NewTable(testMetrics, limits...) }
