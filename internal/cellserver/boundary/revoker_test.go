// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/fence"
)

func bound(host, rv string) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", ResourceVersion: rv}}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.HostReference{Name: host, UID: "host-uid"}
	}
	return i
}

// An instance leaving a host revokes that host at the event's revision; a
// deletion, a new binding or an unchanged one does not. (The follower
// applies the revocation before the event's progress: fence's
// TestFollowerAppliesRevocationsBeforeProgress.)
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
	} {
		r := &instanceRevocations{}
		list := &runtimeapi.MachineInstanceList{}
		if tt.before != "" {
			list.Items = append(list.Items, *bound(tt.before, "5"))
		}
		if err := r.reset(list); err != nil {
			t.Fatal(err)
		}
		revs, err := r.apply(tt.event)
		if err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		var want []fence.Revocation
		if tt.revoked {
			want = []fence.Revocation{{Subject: "a", Revision: 20}}
		}
		if !reflect.DeepEqual(revs, want) {
			t.Errorf("%s: revocations %v, want %v", tt.name, revs, want)
		}
	}
}

// A restart of the revocation watch starts over from its list: the listed
// bindings are known after the reset.
func TestInstanceRevocationsReset(t *testing.T) {
	r := &instanceRevocations{}
	if err := r.reset(&runtimeapi.MachineInstanceList{}); err != nil {
		t.Fatal(err)
	}
	if err := r.reset(&runtimeapi.MachineInstanceList{Items: []runtimeapi.MachineInstance{*bound("a", "15")}}); err != nil {
		t.Fatal(err)
	}
	revs, err := r.apply(watch.Event{Type: watch.Modified, Object: bound("b", "31")})
	if err != nil {
		t.Fatal(err)
	}
	if want := []fence.Revocation{{Subject: "a", Revision: 31}}; !reflect.DeepEqual(revs, want) {
		t.Fatalf("the listed binding was not known after the reset: %v", revs)
	}
}

func TestInstanceRevocationsFailOnAnotherKind(t *testing.T) {
	r := &instanceRevocations{}
	if err := r.reset(&runtimeapi.NetworkAttachmentList{}); err == nil {
		t.Fatal("a list of another kind was accepted")
	}
	if _, err := r.apply(watch.Event{Type: watch.Modified, Object: &runtimeapi.NetworkAttachment{}}); err == nil {
		t.Fatal("an event of another kind was accepted")
	}
}
