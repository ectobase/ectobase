// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

func TestNetworkRuntimeConformance(t *testing.T) {
	f := fake.NewNetworkRuntime()
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{
		Dial:       dialer(fake.Serve(t, f.Register)),
		NewContext: fakeNetworkContext,
	})
	expectClean(t, f)
}

func TestNetworkRuntimeFakePreferred(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	route := func(id string) fake.Route {
		return fake.Route{AttachmentID: id, Node: "node-" + id, Mac: "02:00:00:00:00:" + id[:2]}
	}
	commit := func(id string, epoch int64, mode corev1alpha1.GrantMode) {
		t.Helper()
		r := route(id)
		if _, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: mode, Node: r.Node, Mac: r.Mac}); err != nil {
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
	expect("src", "a MIGRATION_TARGET is announced at lower preference")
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

func TestNetworkRuntimeFakeCommitNeedsNodeAndMac(t *testing.T) {
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, fake.NewNetworkRuntime().Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	for _, req := range []*networkruntimev1alpha1.CommitRequest{
		{AttachmentId: "no-node", Subject: subj, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Mac: "02:00:00:00:00:01"},
		{AttachmentId: "no-mac", Subject: subj, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Node: "node"},
	} {
		if _, err := c.Commit(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Commit %s: got %v, want InvalidArgument", req.GetAttachmentId(), err)
		}
	}
}

// TestNetworkRuntimeRecordsFencedHostAddresses: the fake records the host
// addresses of every Fence of a subject.
func TestNetworkRuntimeRecordsFencedHostAddresses(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	if _, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "Migration"}); err != nil {
		t.Fatal(err)
	}
	if got := f.FencedHostAddresses(subj); len(got) != 0 {
		t.Fatalf("FencedHostAddresses after a Fence without addresses = %v, want none", got)
	}
	if _, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{
		Subject: subj, UpToEpoch: 2, Reason: "PoolLost", HostAddresses: []string{"fd00::2", "10.0.0.1"},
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
