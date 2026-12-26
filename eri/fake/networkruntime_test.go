// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

func TestNetworkRuntimeConformance(t *testing.T) {
	f := fake.NewNetworkRuntime()
	f.ReadBindings(func(binding []byte) string {
		if address, ok := strings.CutPrefix(string(binding), "at/"); ok {
			return address
		}
		return ""
	})
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{
		Dial: dialer(fake.Serve(t, f.Register)),
		BindingAt: func(_ *testing.T, _ *corev1alpha1.NetworkSubject, address string) []byte {
			return []byte("at/" + address)
		},
		NewContext:    fakeNetworkContext,
		SourceBinding: func(_ *testing.T, s *corev1alpha1.NetworkSubject) []byte { return []byte("source/" + s.GetMachineId()) },
		TargetBinding: func(_ *testing.T, s *corev1alpha1.NetworkSubject) []byte { return []byte("target/" + s.GetMachineId()) },
		MaxEpoch:      fake.MaxNetworkEpoch,
		Restart:       func(*testing.T) { f.Restart() },
	})
	expectClean(t, f)
}

// TestNetworkRuntimeConformanceWithoutBindings: a provider whose
// NetworkPlugin answers no binding passes the suite as it is.
func TestNetworkRuntimeConformanceWithoutBindings(t *testing.T) {
	f := fake.NewNetworkRuntime()
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext,
		Restart: func(*testing.T) { f.Restart() }})
	expectClean(t, f)
}

// TestNetworkRuntimeConformanceWithoutHostFencing: a provider that promises nothing
// about a lost host, and is given no addresses, passes the rest.
func TestNetworkRuntimeConformanceWithoutHostFencing(t *testing.T) {
	f := fake.NewNetworkRuntime()
	f.SetCapability(capability.SubjectFencing, "")
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext,
		Restart: func(*testing.T) { f.Restart() }})
	expectClean(t, f)
}

// newDelegatedNIC serves f, with cellRange of nic given to its cell and host h of that
// cell assessed.
func newDelegatedNIC(t *testing.T, f *fake.NetworkRuntime) networkruntimev1alpha1.NetworkRuntimeClient {
	t.Helper()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	if _, err := c.Delegate(t.Context(), delegateNIC); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AssessHosts(t.Context(), &networkruntimev1alpha1.AssessHostsRequest{CellUid: "c1", Hosts: []*corev1alpha1.HostTarget{{Host: incarnation("h")}}}); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNetworkRuntimeFakePreferred(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := newDelegatedNIC(t, f)
	subj := nic
	route := func(id string) fake.Route {
		return fake.Route{AttachmentID: id, Binding: "binding-" + id}
	}
	commit := func(id string, epoch int64, mode corev1alpha1.GrantMode) {
		t.Helper()
		r := route(id)
		if _, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: mode, Binding: []byte(r.Binding), Host: incarnation("h"), Delegation: cellRef}); err != nil {
			t.Fatalf("Commit %s@%d: %v", id, epoch, err)
		}
	}
	expect := func(want, when string) {
		t.Helper()
		got, ok := f.Preferred(subj)
		switch {
		case want == "" && ok:
			t.Fatalf("%s: preferred %v, want none", when, got)
		case want != "" && got != route(want):
			t.Fatalf("%s: preferred %v, want %v", when, got, route(want))
		}
	}

	expect("", "before any Commit")
	commit("g.11", 11, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)
	expect("g.11", "after an ACTIVE Commit")
	commit("g.12", 12, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET)
	expect("g.11", "a MIGRATION_TARGET leaves the traffic with the active holder")
	if _, err := c.Promote(t.Context(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: "g.12", Subject: subj, Epoch: 12, Delegation: cellRef}); err != nil {
		t.Fatal(err)
	}
	expect("g.12", "after Promote")
	if _, err := c.Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "g.11", Subject: subj, Epoch: 11, Delegation: cellRef}); err != nil {
		t.Fatal(err)
	}
	expect("g.12", "after withdrawing the source")
	if _, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 12, Delegation: cellRef}); err != nil {
		t.Fatal(err)
	}
	expect("", "after fencing the preferred holder")
	commit("g.13", 13, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)
	expect("g.13", "after recovery above the watermark")
	if _, err := c.Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "g.13", Subject: subj, Epoch: 13, Delegation: cellRef}); err != nil {
		t.Fatal(err)
	}
	expect("", "after withdrawing the preferred holder")
	// A repeated Promote of the withdrawn holder at the active epoch is a
	// no-op, and leaves the fabric's preference alone.
	if _, err := c.Promote(t.Context(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: "g.13", Subject: subj, Epoch: 13, Delegation: cellRef}); err != nil {
		t.Fatal(err)
	}
	expect("", "after a repeated Promote of the withdrawn holder")
}

// TestNetworkRuntimeFakeBinding: an empty binding is committed, and the
// fake keeps the binding it committed.
func TestNetworkRuntimeFakeBinding(t *testing.T) {
	c := newDelegatedNIC(t, fake.NewNetworkRuntime())
	commit := func(id string, binding []byte) error {
		_, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{
			AttachmentId: id, Subject: nic, Epoch: 11,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: binding, Host: incarnation("h"), Delegation: cellRef,
		})
		return err
	}
	if err := commit("", nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Commit without an id: %v, want InvalidArgument", err)
	}
	for range 2 {
		if err := commit("g.11", nil); err != nil {
			t.Fatalf("Commit with an empty binding: %v", err)
		}
	}
	if err := commit("g.11", []byte("elsewhere")); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Commit with another binding: %v, want CONFLICT", err)
	}
}
