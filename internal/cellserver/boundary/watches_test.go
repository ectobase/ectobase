// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"testing"
	"time"
)

type stopper struct{ stopped int }

func (s *stopper) stop() { s.stopped++ }

func TestWatches(t *testing.T) {
	w := NewWatches()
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
	w := NewWatches()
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
	w := NewWatches()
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
	w := NewWatches()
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
