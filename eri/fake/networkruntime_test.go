// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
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
	f.ShowAddressFences()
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

// TestNetworkRuntimeConformanceWithoutDelegation: a provider without the
// capability refuses Delegate and passes the rest.
func TestNetworkRuntimeConformanceWithoutDelegation(t *testing.T) {
	f := fake.NewNetworkRuntime()
	f.SetCapability(capability.Delegation, "")
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext})
	expectClean(t, f)
}

// TestNetworkRuntimeConformanceWithoutBindings: a provider whose
// NetworkPlugin answers no binding passes the suite as it is.
func TestNetworkRuntimeConformanceWithoutBindings(t *testing.T) {
	f := fake.NewNetworkRuntime()
	f.ShowAddressFences()
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext,
		Restart: func(*testing.T) { f.Restart() }})
	expectClean(t, f)
}

// TestNetworkRuntimeConformanceWithoutAddressFencing: the rows on addresses do
// not run, and the others need none.
func TestNetworkRuntimeConformanceWithoutAddressFencing(t *testing.T) {
	f := fake.NewNetworkRuntime()
	f.SetCapability(capability.AddressFencing, "")
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext,
		Restart: func(*testing.T) { f.Restart() }})
	expectClean(t, f)
}

// TestNetworkRuntimeConformanceWithSubjectFencing: a provider whose Fence needs
// no host to be named, and which holds a cell's binding against its hosts'
// addresses all the same.
func TestNetworkRuntimeConformanceWithSubjectFencing(t *testing.T) {
	f := fake.NewNetworkRuntime()
	f.FenceBySubject()
	f.ReadBindings(func(binding []byte) string {
		address, _ := strings.CutPrefix(string(binding), "at/")
		return address
	})
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext,
		BindingAt: func(_ *testing.T, _ *corev1alpha1.NetworkSubject, address string) []byte {
			return []byte("at/" + address)
		},
		Restart: func(*testing.T) { f.Restart() }})
	expectClean(t, f)
}

func TestNetworkRuntimeFakePreferred(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	route := func(id string) fake.Route {
		return fake.Route{AttachmentID: id, Binding: "binding-" + id}
	}
	commit := func(id string, epoch int64, mode corev1alpha1.GrantMode) {
		t.Helper()
		r := route(id)
		if _, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: mode, Binding: []byte(r.Binding)}); err != nil {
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
	commit("src", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)
	expect("src", "after an ACTIVE Commit")
	commit("dst", 2, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET)
	expect("src", "a MIGRATION_TARGET leaves the traffic with the active holder")
	if _, err := c.Promote(t.Context(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: "dst", Subject: subj, Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	expect("dst", "after Promote")
	if _, err := c.Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "src", Subject: subj, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	expect("dst", "after withdrawing the superseded holder")
	if _, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 2}); err != nil {
		t.Fatal(err)
	}
	expect("", "after fencing the preferred holder")
	commit("next", 3, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)
	expect("next", "after recovery above the watermark")
	if _, err := c.Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "next", Subject: subj, Epoch: 3}); err != nil {
		t.Fatal(err)
	}
	expect("", "after withdrawing the preferred holder")
	// A repeated Promote of the withdrawn holder at the active epoch is a
	// no-op, and leaves the fabric's preference alone.
	if _, err := c.Promote(t.Context(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: "next", Subject: subj, Epoch: 3}); err != nil {
		t.Fatal(err)
	}
	expect("", "after a repeated Promote of the withdrawn holder")
}

// TestNetworkRuntimeFakeBinding: an empty binding is committed, and the
// fake keeps the binding it committed.
func TestNetworkRuntimeFakeBinding(t *testing.T) {
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, fake.NewNetworkRuntime().Register))
	commit := func(id string, binding []byte) error {
		_, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{
			AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}, Epoch: 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: binding,
		})
		return err
	}
	if err := commit("", nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Commit without an id: %v, want InvalidArgument", err)
	}
	for range 2 {
		if err := commit("a", nil); err != nil {
			t.Fatalf("Commit with an empty binding: %v", err)
		}
	}
	if err := commit("a", []byte("elsewhere")); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Commit with another binding: %v, want CONFLICT", err)
	}
}

// TestNetworkRuntimeRecordsFencedHostAddresses: the fake records the host
// addresses of every Fence of a subject.
func TestNetworkRuntimeRecordsFencedHostAddresses(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	if _, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "Manual"}); err != nil {
		t.Fatal(err)
	}
	if got := f.FencedHostAddresses(subj); len(got) != 0 {
		t.Fatalf("FencedHostAddresses after a Fence without addresses = %v, want none", got)
	}
	if _, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{
		Subject: subj, UpToEpoch: 2, Reason: "CellLost", HostAddresses: []string{"fd00::2", "10.0.0.1"},
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := f.FencedHostAddresses(subj), []string{"10.0.0.1", "fd00::2"}; !slices.Equal(got, want) {
		t.Fatalf("FencedHostAddresses = %v, want %v", got, want)
	}
	if got := f.FencedHostAddresses(&corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth1"}); len(got) != 0 {
		t.Fatalf("FencedHostAddresses of a subject never fenced = %v, want none", got)
	}
}

// TestNetworkRuntimeMissHost: a Fence whose addresses miss the host says so,
// and fences the subject all the same.
func TestNetworkRuntimeMissHost(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	fence := func(want string, addresses ...string) {
		t.Helper()
		resp, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost", HostAddresses: addresses})
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.GetHostNotCutOff(); got != want {
			t.Fatalf("host_not_cut_off = %q, want %q", got, want)
		}
	}
	if err := f.MissHost(subj, "it was at 10.0.0.9"); err != nil {
		t.Fatal(err)
	}
	fence("it was at 10.0.0.9", "10.0.0.1")
	fence("")
	_, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: "a", Subject: subj, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
	})
	if eristatus.Reason(err) != eristatus.ReasonFenced {
		t.Fatalf("Commit at the fenced epoch: %v, want FENCED", err)
	}
	if err := f.MissHost(subj, ""); err != nil {
		t.Fatal(err)
	}
	fence("", "10.0.0.1")
}
