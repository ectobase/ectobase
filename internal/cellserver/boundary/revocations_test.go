// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import "testing"

type stopper struct{ stopped bool }

func (s *stopper) stop() { s.stopped = true }

func TestRevocations(t *testing.T) {
	r := NewRevocations()
	if r.Synced() {
		t.Fatal("synced before the floor is set")
	}
	r.SetFloor(100)
	if !r.Synced() {
		t.Fatal("not synced")
	}

	a1, a2, b := &stopper{}, &stopper{}, &stopper{}
	for _, tc := range []struct {
		host string
		w    *stopper
		rv   *uint64
	}{{"a", a1, nil}, {"a", a2, ref(uint64(150))}, {"b", b, nil}} {
		if err := r.open(tc.host, tc.rv, tc.w); err != nil {
			t.Fatalf("open %s: %v", tc.host, err)
		}
	}
	if err := r.open("a", ref(uint64(99)), &stopper{}); err == nil {
		t.Fatal("a resume below the floor opened")
	}

	if !r.deliver("a", a1, 180) || !r.deliver("a", a2, 175) {
		t.Fatal("delivery to an open watch refused")
	}
	r.Revoke("a", 170) // the revoking change is older than what a1 already delivered
	if !a1.stopped || !a2.stopped || b.stopped {
		t.Fatalf("stopped a1=%v a2=%v b=%v", a1.stopped, a2.stopped, b.stopped)
	}
	if r.deliver("a", a1, 190) {
		t.Fatal("delivered after the revocation")
	}
	for _, rv := range []uint64{170, 180} {
		if err := r.open("a", ref(rv), &stopper{}); err == nil {
			t.Fatalf("a resume from %d (at or below the highest delivered RV) opened", rv)
		}
	}
	if err := r.open("a", ref(uint64(181)), &stopper{}); err != nil {
		t.Fatalf("a resume after everything delivered: %v", err)
	}
	if err := r.open("b", ref(uint64(120)), &stopper{}); err != nil {
		t.Fatalf("b is unaffected: %v", err)
	}
}

func ref[T any](v T) *T { return &v }
