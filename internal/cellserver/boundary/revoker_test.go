// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/fence"
)

func bound(host, rv string) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", ResourceVersion: rv}}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.HostReference{Name: host, UID: "host-uid", Generation: "x"}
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

func hostOfUID(name string, uid types.UID, rv string) *runtimeapi.Host {
	return &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: name, UID: uid, ResourceVersion: rv}}
}

// TestHostRevocations (B7.4b.15 Step 3; design §4.20): a Host deleted,
// created, or seen with another UID revokes its name at the event's
// revision, and the table follows its current UID; an ordinary update of
// the same incarnation revokes nothing.
func TestHostRevocations(t *testing.T) {
	for _, tt := range []struct {
		name    string
		before  types.UID // the Host's UID in the list, "" for none
		event   watch.Event
		revoked bool
		uid     types.UID // the table's UID after the event
	}{
		{"deleted", "u1", watch.Event{Type: watch.Deleted, Object: hostOfUID("a", "u1", "20")}, true, ""},
		{"created", "", watch.Event{Type: watch.Added, Object: hostOfUID("a", "u2", "20")}, true, "u2"},
		{"recreated, seen modified with another UID", "u1", watch.Event{Type: watch.Modified, Object: hostOfUID("a", "u2", "20")}, true, "u2"},
		{"an ordinary update", "u1", watch.Event{Type: watch.Modified, Object: hostOfUID("a", "u1", "20")}, false, "u1"},
	} {
		b := &Boundary{}
		r := &hostRevocations{b: b}
		list := &runtimeapi.HostList{}
		if tt.before != "" {
			list.Items = append(list.Items, *hostOfUID("a", tt.before, "5"))
		}
		if err := r.reset(list); err != nil {
			t.Fatal(err)
		}
		if got := b.HostUID("a"); got != tt.before {
			t.Fatalf("%s: the list left UID %q", tt.name, got)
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
		if got := b.HostUID("a"); got != tt.uid {
			t.Errorf("%s: the table holds UID %q, want %q", tt.name, got, tt.uid)
		}
	}
	// A reset drops what the list does not show.
	b := &Boundary{}
	r := &hostRevocations{b: b}
	_ = r.reset(&runtimeapi.HostList{Items: []runtimeapi.Host{*hostOfUID("a", "u1", "5")}})
	_ = r.reset(&runtimeapi.HostList{})
	if got := b.HostUID("a"); got != "" {
		t.Errorf("after a reset without host a: %q", got)
	}
}

// TestCredentialRevocations (B7.4b.15 Step 3): a RevokedHostCredential
// created revokes its host at its revision and its fingerprint is retired
// from then on; deleted (past its certificate's expiry), it is forgotten.
func TestCredentialRevocations(t *testing.T) {
	b := &Boundary{}
	r := &credentialRevocations{b: b}
	cred := &runtimeapi.RevokedHostCredential{ObjectMeta: metav1.ObjectMeta{Name: "sha256-aa", ResourceVersion: "30"},
		Spec: runtimeapi.RevokedHostCredentialSpec{Host: "a"}}
	if err := r.reset(&runtimeapi.RevokedHostCredentialList{}); err != nil {
		t.Fatal(err)
	}
	revs, err := r.apply(watch.Event{Type: watch.Added, Object: cred})
	if err != nil || !reflect.DeepEqual(revs, []fence.Revocation{{Subject: "a", Revision: 30}}) || !b.Revoked("sha256-aa") {
		t.Fatalf("created: %v %v, revoked %v", revs, err, b.Revoked("sha256-aa"))
	}
	provider := &runtimeapi.RevokedHostCredential{ObjectMeta: metav1.ObjectMeta{Name: "sha256-cc", ResourceVersion: "31"},
		Spec: runtimeapi.RevokedHostCredentialSpec{Provider: "volumepool/ssd"}}
	if revs, err := r.apply(watch.Event{Type: watch.Added, Object: provider}); err != nil || revs != nil || !b.Revoked("sha256-cc") {
		t.Errorf("a provider's: %v %v, revoked %v; want no host revoked", revs, err, b.Revoked("sha256-cc"))
	}
	if b.Revoked("sha256-bb") {
		t.Error("another fingerprint is retired")
	}
	if revs, _ := r.apply(watch.Event{Type: watch.Deleted, Object: cred}); revs != nil || b.Revoked("sha256-aa") {
		t.Errorf("deleted: %v, revoked %v", revs, b.Revoked("sha256-aa"))
	}
	_ = r.reset(&runtimeapi.RevokedHostCredentialList{Items: []runtimeapi.RevokedHostCredential{*cred}})
	if !b.Revoked("sha256-aa") {
		t.Error("a reset forgot a listed credential")
	}
}
