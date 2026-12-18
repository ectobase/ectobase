// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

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
