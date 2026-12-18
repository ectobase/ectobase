// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import "testing"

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
	w.Revoke("a")
	if a1.stopped != 1 || a2.stopped != 1 || b.stopped != 0 {
		t.Fatalf("stopped a1=%d a2=%d b=%d", a1.stopped, a2.stopped, b.stopped)
	}
	if w.registered("a", a1) || w.registered("a", a2) {
		t.Fatal("a revoked watch is still registered")
	}
	if !w.registered("b", b) {
		t.Fatal("another host's watch was revoked")
	}
	w.Revoke("a") // nothing open: nothing stopped twice
	if a1.stopped != 1 {
		t.Fatalf("a1 stopped %d times", a1.stopped)
	}
	w.remove("b", b)
	if w.registered("b", b) {
		t.Fatal("a removed watch is still registered")
	}
}
