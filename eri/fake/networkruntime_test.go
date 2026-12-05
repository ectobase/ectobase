// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

func TestNetworkRuntimeConformance(t *testing.T) {
	conn := fake.Serve(t, fake.NewNetworkRuntime().Register)
	conformance.NetworkRuntime(t, func(*testing.T) grpc.ClientConnInterface { return conn })
}

func TestNetworkRuntimeFakePreferred(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	commit := func(id string, epoch int64, mode corev1alpha1.GrantMode) {
		t.Helper()
		if _, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: mode}); err != nil {
			t.Fatalf("Commit %s@%d: %v", id, epoch, err)
		}
	}
	expect := func(want, when string) {
		t.Helper()
		if got := f.Preferred(subj); got != want {
			t.Fatalf("%s: preferred %q, want %q", when, got, want)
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
}
