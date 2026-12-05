// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// NetworkRuntime checks a NetworkRuntime endpoint against ERI spec §3.
func NetworkRuntime(t *testing.T, dial Dialer) {
	sd := networkruntimev1alpha1.File_ectobase_eri_networkruntime_v1alpha1_networkruntime_proto.Services().ByName("NetworkRuntime")
	Identity(t, dial, string(sd.FullName()))

	const (
		active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	)
	client := func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient {
		return networkruntimev1alpha1.NewNetworkRuntimeClient(dial(t))
	}
	commit := func(t *testing.T, c networkruntimev1alpha1.NetworkRuntimeClient, req *networkruntimev1alpha1.CommitRequest) error {
		t.Helper()
		_, err := c.Commit(t.Context(), req)
		return err
	}
	withdraw := func(t *testing.T, c networkruntimev1alpha1.NetworkRuntimeClient, req *networkruntimev1alpha1.CommitRequest) error {
		t.Helper()
		_, err := c.Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{
			AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch(),
		})
		return err
	}

	t.Run("Commit is idempotent", func(t *testing.T) {
		c := client(t)
		req := commitReq(unique("att"), newNetworkSubject(), 1, active)
		expectOK(t, commit(t, c, req), "Commit")
		expectOK(t, commit(t, c, req), "repeated Commit")
	})

	t.Run("Commit with the same id at a different epoch is CONFLICT", func(t *testing.T) {
		c, id, subj := client(t), unique("att"), newNetworkSubject()
		expectOK(t, commit(t, c, commitReq(id, subj, 1, active)), "Commit")
		expectReason(t, commit(t, c, commitReq(id, subj, 2, active)), eristatus.ReasonConflict)
	})

	t.Run("Commit with the same id and different context is CONFLICT", func(t *testing.T) {
		c := client(t)
		req := commitReq(unique("att"), newNetworkSubject(), 1, active)
		expectOK(t, commit(t, c, req), "Commit")
		changed := proto.CloneOf(req)
		changed.Context = []byte("different-context")
		expectReason(t, commit(t, c, changed), eristatus.ReasonConflict)
	})

	t.Run("Commit of a second holder at the active epoch is CONFLICT", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 1, active)), "Commit")
		expectReason(t, commit(t, c, commitReq(unique("att"), subj, 1, active)), eristatus.ReasonConflict)
	})

	t.Run("Commit below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 2, active)), "Commit at epoch 2")
		expectReason(t, commit(t, c, commitReq(unique("att"), subj, 1, active)), eristatus.ReasonStaleEpoch)
	})

	t.Run("a superseded holder's re-Commit is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		old := commitReq(unique("att"), subj, 1, active)
		expectOK(t, commit(t, c, old), "Commit at epoch 1")
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 2, active)), "Commit at epoch 2")
		expectReason(t, commit(t, c, old), eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET at the active epoch is MODE_CONFLICT", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 2, active)), "Commit active")
		expectReason(t, commit(t, c, commitReq(unique("att"), subj, 2, target)), eristatus.ReasonModeConflict)
	})

	t.Run("a MIGRATION_TARGET below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 2, active)), "Commit active")
		expectReason(t, commit(t, c, commitReq(unique("att"), subj, 1, target)), eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET with no active holder is MODE_CONFLICT", func(t *testing.T) {
		expectReason(t, commit(t, client(t), commitReq(unique("att"), newNetworkSubject(), 2, target)), eristatus.ReasonModeConflict)
	})

	t.Run("a second MIGRATION_TARGET is CONFLICT", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 1, active)), "Commit active")
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 2, target)), "Commit target")
		expectReason(t, commit(t, c, commitReq(unique("att"), subj, 3, target)), eristatus.ReasonConflict)
	})

	t.Run("dual-hold, then Promote, then the old holder is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		src := commitReq(unique("att"), subj, 1, active)
		dst := commitReq(unique("att"), subj, 2, target)
		expectOK(t, commit(t, c, src), "Commit active")
		expectOK(t, commit(t, c, dst), "Commit target")
		expectOK(t, commit(t, c, src), "re-Commit active during dual-hold")
		expectOK(t, commit(t, c, dst), "re-Commit target during dual-hold")

		promote := &networkruntimev1alpha1.PromoteRequest{AttachmentId: dst.GetAttachmentId(), Subject: subj, Epoch: 2}
		_, err := c.Promote(t.Context(), promote)
		expectOK(t, err, "Promote")
		_, err = c.Promote(t.Context(), promote)
		expectOK(t, err, "repeated Promote (no-op)")
		expectReason(t, commit(t, c, src), eristatus.ReasonStaleEpoch)
	})

	t.Run("Withdraw always succeeds", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		expectOK(t, withdraw(t, c, commitReq(unique("att"), newNetworkSubject(), 1, active)), "Withdraw of an unknown holder")

		old := commitReq(unique("att"), subj, 1, active)
		expectOK(t, commit(t, c, old), "Commit at epoch 1")
		expectOK(t, commit(t, c, commitReq(unique("att"), subj, 2, active)), "Commit at epoch 2")
		for range 2 {
			expectOK(t, withdraw(t, c, old), "Withdraw of a superseded holder")
		}
		expectReason(t, commit(t, c, old), eristatus.ReasonStaleEpoch)
	})

	fenceRows(t, fencing[*corev1alpha1.NetworkSubject]{
		verb: "Commit",
		newSubject: func(*testing.T) *corev1alpha1.NetworkSubject {
			return newNetworkSubject()
		},
		acquire: func(t *testing.T, subj *corev1alpha1.NetworkSubject, id string, epoch int64) error {
			return commit(t, client(t), commitReq(id, subj, epoch, active))
		},
		fence: func(t *testing.T, subj *corev1alpha1.NetworkSubject, upTo int64) error {
			_, err := client(t).Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: upTo, Reason: "conformance"})
			return err
		},
		unfence: func(t *testing.T, subj *corev1alpha1.NetworkSubject) error {
			_, err := client(t).Unfence(t.Context(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
			return err
		},
	})
}

func commitReq(id string, subj *corev1alpha1.NetworkSubject, epoch int64, mode corev1alpha1.GrantMode) *networkruntimev1alpha1.CommitRequest {
	return &networkruntimev1alpha1.CommitRequest{
		AttachmentId: id,
		Subject:      subj,
		Epoch:        epoch,
		Mode:         mode,
		Context:      []byte("conformance-context"),
	}
}
