// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// TestHeld: an attachment is held until it is released, and a block until it is
// ended. The number of blocks ever made keeps one that ended.
func TestHeld(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needsStatements bool) {
		held := func(when string, attachments, blocks, blocked int) {
			t.Helper()
			if h := w.backend.Held(); len(h.Attachments) != attachments || len(h.Blocks) != blocks || h.Blocked != blocked {
				t.Fatalf("%s: %+v; want %d attachments, %d blocks and %d ever made", when, h, attachments, blocks, blocked)
			}
		}
		w.volume("vol")
		held("nothing attached", 0, 0, 0)
		first := w.attach("vol", "a", 11, modeActive)
		held("attached", 1, 0, 0)
		if err := w.unpublish(first, w.letsGo(first)); err != nil {
			t.Fatal(err)
		}
		held("released", 0, 0, 0)

		lost := w.attach("vol", "b", 12, modeActive)
		w.must("Fence", func() error { return w.fence("vol", 12) })
		if !needsStatements {
			held("fenced, by a backend that keeps nothing against a client", 1, 0, 0)
		} else {
			held("fenced", 1, 1, 1)
			w.must("a repeated Fence", func() error { return w.fence("vol", 12) })
			held("fenced twice", 1, 1, 1)
			if err := w.unpublish(lost, w.letsGo(lost)); err != nil {
				t.Fatal(err)
			}
			held("the client is gone", 0, 0, 1)
		}

		// The addresses of a Fence are blocks as well, until Unfence.
		w.volume("addressed")
		before := w.backend.Held()
		if _, err := w.runtime.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "addressed", UpToEpoch: 11, Reason: "HostLost", HostAddresses: []string{"192.0.2.1"}, Delegation: cellOf("addressed")}); err != nil {
			t.Fatal(err)
		}
		held("an address", len(before.Attachments), len(before.Blocks)+1, before.Blocked+1)
	})
}

// TestHeldDelegations: a delegation is held until central ends it, whether the cell has an
// attachment by it or not, and a prepared one as well.
func TestHeldDelegations(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	held := func(when string, want ...string) {
		t.Helper()
		if h := f.Held(); !slices.Equal(h.Delegations, want) || len(h.Attachments) > 0 {
			t.Fatalf("%s: %+v; want the delegations %q", when, h, want)
		}
	}
	delegate := func(d *corev1alpha1.Delegation) {
		t.Helper()
		if _, err := c.Delegate(t.Context(), &networkruntimev1alpha1.DelegateRequest{Subject: subj, Delegation: d}); err != nil {
			t.Fatal(err)
		}
	}
	end := func(d *corev1alpha1.Delegation) {
		t.Helper()
		if _, err := c.Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: d.GetBaseAttachmentId(), Subject: subj, Epoch: d.GetBaseEpoch(),
			EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: d.GetAssignmentUid(), UpToEpoch: d.GetUpToEpoch()}}); err != nil {
			t.Fatal(err)
		}
	}
	first := &corev1alpha1.Delegation{AssignmentUid: "a1", CellUid: "c1", BaseEpoch: 10, UpToEpoch: 20, BaseAttachmentId: "g1"}
	second := &corev1alpha1.Delegation{AssignmentUid: "a2", CellUid: "c2", BaseEpoch: 22, UpToEpoch: 30, BaseAttachmentId: "g2", HandoverFromAssignmentUid: "a1"}
	held("nothing delegated")
	delegate(first)
	held("one cell", "m/eth0 for cell c1 up to epoch 20")
	delegate(second)
	held("another cell prepared", "m/eth0 for cell c1 up to epoch 20", "m/eth0 for cell c2 up to epoch 30")
	end(second)
	held("the prepared one ended", "m/eth0 for cell c1 up to epoch 20")
	end(first)
	held("both ended")
}

// TestHeldAfterAFailedHandover: central ends the prepared delegation of a volume, and
// starts anew. The client of the target may be left on a host that is lost. It counts as
// one that can write from the moment on that a Promote began to let it, until it is cut
// off, and never without one.
func TestHeldAfterAFailedHandover(t *testing.T) {
	first := &corev1alpha1.Delegation{AssignmentUid: "a1", CellUid: "c1", BaseEpoch: 10, UpToEpoch: 20, BaseAttachmentId: "g1"}
	second := &corev1alpha1.Delegation{AssignmentUid: "a2", CellUid: "c2", BaseEpoch: 22, UpToEpoch: 30, BaseAttachmentId: "g2", HandoverFromAssignmentUid: "a1"}
	toSecond := &corev1alpha1.DelegationRef{AssignmentUid: "a2", CellUid: "c2"}
	third := &corev1alpha1.Delegation{AssignmentUid: "a3", CellUid: "c2", BaseEpoch: 31, UpToEpoch: 40, BaseAttachmentId: "g3"}
	for what, end := range map[string]func(ctx context.Context, c volumeruntimev1alpha1.VolumeRuntimeClient) error{
		"a Fence at its base epoch": func(ctx context.Context, c volumeruntimev1alpha1.VolumeRuntimeClient) error {
			_, err := c.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 22, Reason: "HostLost"})
			return err
		},
		"the release of its base grant": func(ctx context.Context, c volumeruntimev1alpha1.VolumeRuntimeClient) error {
			_, err := c.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g2", VolumeId: "vol", Epoch: 22,
				EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: "a2", UpToEpoch: 30}})
			return err
		},
	} {
		for _, half := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, promotion begun: %v", what, half), func(t *testing.T) {
				f := fake.NewVolumeRuntime()
				f.NeedStatements(fake.NewCellCAs().Roots)
				c := newVolume(t, f)
				must := func(what string, err error) {
					t.Helper()
					if err != nil {
						t.Fatalf("%s: %v", what, err)
					}
				}
				attach := func(id, client string, epoch int64, mode corev1alpha1.GrantMode, d *corev1alpha1.DelegationRef) (credential []byte) {
					t.Helper()
					_, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: id, VolumeId: "vol", Epoch: epoch, Mode: mode, Delegation: d})
					must("Publish of "+id, err)
					resp, err := c.AuthorizeHost(t.Context(), &volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: id, VolumeId: "vol", Epoch: epoch, Mode: mode, Delegation: d,
						Host: incarnation("host-of-" + client), Addresses: []string{"192.0.2.1"}, CellUid: "c2", InstanceUid: id, MachineEpoch: epoch, BindingRevision: 1})
					must("AuthorizeHost of "+id, err)
					must("Connect of "+id, f.Connect(id, client, resp.GetCredential()))
					return resp.GetCredential()
				}
				promote := func() error {
					_, err := c.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: "g2.23", VolumeId: "vol", Epoch: 23, Delegation: toSecond,
						Host: incarnation("host-of-target"), BindingRevision: 1})
					return err
				}
				for _, d := range []*corev1alpha1.Delegation{first, second} {
					_, err := c.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: "vol", Delegation: d})
					must("Delegate", err)
				}
				// The source, which no host ever got.
				toFirst := &corev1alpha1.DelegationRef{AssignmentUid: "a1", CellUid: "c1"}
				_, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: "g1.11", VolumeId: "vol", Epoch: 11, Mode: modeActive, Delegation: toFirst})
				must("Publish of the source", err)
				credential := attach("g2.23", "target", 23, modeTarget, toSecond)
				_, err = c.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g1.11", VolumeId: "vol", Epoch: 11, Delegation: toFirst})
				must("Unpublish of the source", err)
				if half {
					f.HoldPromotion("g2.23", true)
					if promote() == nil {
						t.Fatal("a held Promote is OK")
					}
					f.HoldPromotion("g2.23", false)
				}
				if got := f.CanWrite("target"); got != half {
					t.Fatalf("the target can write: %v, want %v", got, half)
				}
				must("central's end", end(t.Context(), c))
				if err := f.Connect("g2.23", "late", credential); err == nil && f.CanWrite("late") {
					t.Error("a client of the target that connects after central's end can write")
				}
				_, err = c.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g2.23", VolumeId: "vol", Epoch: 23, Delegation: toSecond})
				must("its cell's Unpublish", err)
				_, err = c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 30, Reason: "HostLost"})
				must("central's Fence of both", err)
				_, err = c.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: "vol", Delegation: third})
				must("Delegate to the next cell", err)
				attach("g3.32", "next", 32, modeActive, &corev1alpha1.DelegationRef{AssignmentUid: "a3", CellUid: "c2"})
				if promote() == nil {
					t.Fatal("the old target is promoted beside the next holder")
				}
				if f.CanWrite("target") || !f.CanWrite("next") {
					t.Fatalf("the old target can write: %v, the next holder: %v", f.CanWrite("target"), f.CanWrite("next"))
				}
				if h := f.Held(); len(h.Contested) > 0 || len(h.HalfPromoted) > 0 {
					t.Fatalf("held after it: %+v", h)
				}
			})
		}
	}
}
