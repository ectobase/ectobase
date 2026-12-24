// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
)

func lease(ns, name, holder string, seconds int32) *coordinationv1.Lease {
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: "lease-uid"},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder), LeaseDurationSeconds: ptr.To(seconds),
			RenewTime: ptr.To(metav1.NewMicroTime(time.Unix(100, 0)))},
	}
}

func TestLease(t *testing.T) {
	p := testPlugin()
	renewed := func(l *coordinationv1.Lease) *coordinationv1.Lease {
		l = l.DeepCopy()
		l.ResourceVersion = "2"
		l.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Unix(200, 0)))
		return l
	}
	// Its holder names the Host incarnation and the computelet session.
	const session = "0f6c1e2a-8a3b-4c5d-9e7f-102030405060"
	holder := string(hostUID("a")) + "/" + session
	own := lease("ectobase-system", "a", holder, 40)
	for _, tt := range []struct {
		name     string
		op       admission.Operation
		cur, old runtime.Object
		admit    bool
	}{
		{"create own", admission.Create, own, nil, true},
		{"create own, the type set (the internal Lease is v1)", admission.Create, func() runtime.Object {
			l := own.DeepCopy()
			l.APIVersion, l.Kind = "coordination.k8s.io/v1", "Lease"
			return l
		}(), nil, true},
		{"renew own", admission.Update, renewed(own), own, true},
		{"another host's name", admission.Create, lease("ectobase-system", "b", holder, 40), nil, false},
		{"the election namespace", admission.Create, lease("ectobase-election", "a", holder, 40), nil, false},
		{"the broker's election Lease", admission.Update, renewed(lease("ectobase-election", "ectobase-broker", "a", 40)),
			lease("ectobase-election", "ectobase-broker", "x", 40), false},
		{"held by another", admission.Update, renewed(lease("ectobase-system", "a", "b", 40)), own, false},
		{"held by the host's name alone", admission.Update, renewed(lease("ectobase-system", "a", "a", 40)), own, false},
		{"held for another incarnation", admission.Update, renewed(lease("ectobase-system", "a", "hu-a-old/"+session, 40)), own, false},
		{"a session that is no UUID", admission.Update, renewed(lease("ectobase-system", "a", string(hostUID("a"))+"/s1", 40)), own, false},
		{"a new session", admission.Update, renewed(lease("ectobase-system", "a", string(hostUID("a"))+"/1a2b3c4d-0000-4000-8000-000000000001", 40)), own, true},
		{"no holder", admission.Update, func() runtime.Object { l := renewed(own); l.Spec.HolderIdentity = nil; return l }(), own, false},
		{"no duration", admission.Update, func() runtime.Object { l := renewed(own); l.Spec.LeaseDurationSeconds = nil; return l }(), own, false},
		{"too short", admission.Update, renewed(lease("ectobase-system", "a", holder, 5)), own, false},
		{"too long", admission.Update, renewed(lease("ectobase-system", "a", holder, 120)), own, false},
		{"leaseTransitions", admission.Update, func() runtime.Object { l := renewed(own); l.Spec.LeaseTransitions = ptr.To[int32](3); return l }(), own, false},
		{"strategy", admission.Update, func() runtime.Object {
			l := renewed(own)
			l.Spec.Strategy = ptr.To(coordinationv1.OldestEmulationVersion)
			return l
		}(), own, false},
		{"a label", admission.Update, func() runtime.Object { l := renewed(own); l.Labels = map[string]string{"x": "y"}; return l }(), own, false},
		{"delete", admission.Delete, own, own, false},
	} {
		if err := validate(p, attrs(hypervisor("a"), tt.op, "", tt.cur, tt.old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}

// TestLeaseHostReadFailsClosed: a Lease write whose Host cannot be read is
// refused; a Lease of a host with no Host yet is refused too, and one of a Host
// that has no generation yet (M5 contracts, 13.17.9: the name comes first).
func TestLeaseHostReadFailsClosed(t *testing.T) {
	holder := string(hostUID("a")) + "/0f6c1e2a-8a3b-4c5d-9e7f-102030405060"
	for name, read := range map[string]func(context.Context, string) (*runtimeapi.Host, error){
		"a read error": func(context.Context, string) (*runtimeapi.Host, error) { return nil, errors.New("etcd down") },
		"no Host":      func(context.Context, string) (*runtimeapi.Host, error) { return nil, nil },
		"no generation": func(_ context.Context, name string) (*runtimeapi.Host, error) {
			return &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: name, UID: hostUID(name)}}, nil
		},
	} {
		p := New(Options{HostLeaseNamespace: "ectobase-system", LeaseDurationMin: 10 * time.Second, LeaseDurationMax: time.Minute, Host: read})
		if err := validate(p, attrs(hypervisor("a"), admission.Create, "", lease("ectobase-system", "a", holder, 40), nil)); err == nil {
			t.Errorf("%s: admitted", name)
		} else if (name == "a read error") != apierrors.IsServiceUnavailable(err) {
			t.Errorf("%s: %v: only a read error is 503 with Retry-After (B7.4b review, I3)", name, err)
		}
	}
}

// TestLeaseJournal: the host Lease's journal annotation (cell allocation
// and fencing design §4.19, T5): the hypervisor sets it when absent and
// raises its generation for the same journal; it never changes the
// journal, lowers the generation, or removes it. (A cell admin's removal
// is no hypervisor write.)
func TestLeaseJournal(t *testing.T) {
	p := testPlugin()
	holder := string(hostUID("a")) + "/0f6c1e2a-8a3b-4c5d-9e7f-102030405060"
	const id, other = "3b7e0000-0000-4000-8000-000000000000", "4c8f0000-0000-4000-8000-000000000000"
	with := func(journal string) *coordinationv1.Lease {
		l := lease("ectobase-system", "a", holder, 40)
		if journal != "" {
			l.Annotations = map[string]string{"runtime.ectobase.dev/journal": journal}
		}
		return l
	}
	renewed := func(l *coordinationv1.Lease) *coordinationv1.Lease {
		l = l.DeepCopy()
		l.ResourceVersion = "2"
		l.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Unix(200, 0)))
		return l
	}
	for _, tt := range []struct {
		name     string
		op       admission.Operation
		cur, old *coordinationv1.Lease
		admit    bool
	}{
		{"set on a create", admission.Create, with(id + "/1"), nil, true},
		{"set when absent", admission.Update, renewed(with(id + "/1")), with(""), true},
		{"kept", admission.Update, renewed(with(id + "/4")), with(id + "/4"), true},
		{"the generation raised", admission.Update, renewed(with(id + "/5")), with(id + "/4"), true},
		{"the generation lowered", admission.Update, renewed(with(id + "/3")), with(id + "/4"), false},
		{"another journal", admission.Update, renewed(with(other + "/5")), with(id + "/4"), false},
		{"removed", admission.Update, renewed(with("")), with(id + "/4"), false},
		{"not <journalID>/<generation>", admission.Update, renewed(with(id)), with(""), false},
		{"a generation that is no number", admission.Update, renewed(with(id + "/x")), with(""), false},
		{"another annotation", admission.Update, func() *coordinationv1.Lease {
			l := renewed(with(id + "/4"))
			l.Annotations["x"] = "y"
			return l
		}(), with(id + "/4"), false},
	} {
		var old runtime.Object
		if tt.old != nil {
			old = tt.old
		}
		if err := validate(p, attrs(hypervisor("a"), tt.op, "", tt.cur, old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}

// TestLeaseLostMarker (design §4.21): once the hostwatch marked a host's
// Lease lost for an incarnation, no session of that incarnation writes the
// Lease again, and the refusal names hostlease.CauseLost, which ends the
// computelet's session; a host never sets, changes or removes the marker.
// A marker of an incarnation that is gone stays, inert, under the new one.
func TestLeaseLostMarker(t *testing.T) {
	p := testPlugin()
	const session, next = "0f6c1e2a-8a3b-4c5d-9e7f-102030405060", "1a2b3c4d-0000-4000-8000-000000000001"
	holder := string(hostUID("a")) + "/" + session
	marked := func(l *coordinationv1.Lease, marker string) *coordinationv1.Lease {
		l = l.DeepCopy()
		l.Annotations = map[string]string{runtimev1alpha1.AnnotationLost: marker}
		return l
	}
	renewed := func(l *coordinationv1.Lease) *coordinationv1.Lease {
		l = l.DeepCopy()
		l.ResourceVersion = "3"
		l.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Unix(200, 0)))
		return l
	}
	own := lease("ectobase-system", "a", holder, 40)
	mine := hostlease.Marker(holder, "1")
	gone := hostlease.Marker("hu-a-old/"+session, "1")
	for _, tt := range []struct {
		name     string
		cur, old *coordinationv1.Lease
		admit    bool
		lost     bool // refused with hostlease.CauseLost
	}{
		{"renew a marked Lease", renewed(marked(own, mine)), marked(own, mine), false, true},
		{"renew a marked Lease in a new session", renewed(marked(lease("ectobase-system", "a", string(hostUID("a"))+"/"+next, 40), mine)),
			marked(own, mine), false, true},
		{"remove the marker", renewed(own), marked(own, mine), false, false},
		{"remove the marker without renewing", own, marked(own, mine), false, false},
		{"change the marker", renewed(marked(own, gone)), marked(own, mine), false, false},
		{"set a marker", renewed(marked(own, mine)), own, false, false},
		{"create a marked Lease", marked(own, mine), nil, false, false},
		{"renew a Lease marked for an incarnation that is gone", renewed(marked(own, gone)), marked(own, gone), true, false},
	} {
		var old runtime.Object
		op := admission.Create
		if tt.old != nil {
			old, op = tt.old, admission.Update
		}
		err := validate(p, attrs(hypervisor("a"), op, "", tt.cur, old))
		if (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
		if got := hostlease.RefusedLost(err); got != tt.lost {
			t.Errorf("%s: refused for the loss %t, want %t: %v", tt.name, got, tt.lost, err)
		}
	}
}
