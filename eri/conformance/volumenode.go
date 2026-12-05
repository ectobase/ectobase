// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"
)

// VolumeNode checks a VolumeNode endpoint against ERI spec §3.
func VolumeNode(t *testing.T, dial Dialer) {
	sd := volumenodev1alpha1.File_ectobase_eri_volumenode_v1alpha1_volumenode_proto.Services().ByName("VolumeNode")
	Identity(t, dial, string(sd.FullName()))

	const (
		active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	)
	client := func(t *testing.T) volumenodev1alpha1.VolumeNodeClient {
		return volumenodev1alpha1.NewVolumeNodeClient(dial(t))
	}
	stage := func(t *testing.T, c volumenodev1alpha1.VolumeNodeClient, req *volumenodev1alpha1.StageRequest) (*volumenodev1alpha1.StageResponse, error) {
		t.Helper()
		resp, err := c.Stage(t.Context(), req)
		if err == nil && resp.GetDevice().GetKind() == nil {
			t.Fatalf("Stage returned no device (%v)", resp)
		}
		return resp, err
	}

	t.Run("Stage is idempotent", func(t *testing.T) {
		c := client(t)
		req := stageReq(unique("att"), unique("vol"), 1, active)
		first, err := stage(t, c, req)
		expectOK(t, err, "Stage")
		if first.GetDecrypted() {
			t.Fatal("Stage without an at-rest key must not report decrypted")
		}
		second, err := stage(t, c, req)
		expectOK(t, err, "repeated Stage")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated Stage returned %v, want the first response %v", second, first)
		}
	})

	t.Run("Stage with the same id at a different epoch is CONFLICT", func(t *testing.T) {
		c, id, vol := client(t), unique("att"), unique("vol")
		_, err := stage(t, c, stageReq(id, vol, 1, active))
		expectOK(t, err, "Stage")
		_, err = stage(t, c, stageReq(id, vol, 2, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Stage with the same id and different content is CONFLICT", func(t *testing.T) {
		c := client(t)
		req := stageReq(unique("att"), unique("vol"), 1, active)
		_, err := stage(t, c, req)
		expectOK(t, err, "Stage")
		changed := proto.Clone(req).(*volumenodev1alpha1.StageRequest)
		changed.ReadOnly = !changed.ReadOnly
		_, err = stage(t, c, changed)
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Stage of a second holder at the active epoch is CONFLICT", func(t *testing.T) {
		c, vol := client(t), unique("vol")
		_, err := stage(t, c, stageReq(unique("att"), vol, 1, active))
		expectOK(t, err, "Stage")
		_, err = stage(t, c, stageReq(unique("att"), vol, 1, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Stage below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c, vol := client(t), unique("vol")
		_, err := stage(t, c, stageReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Stage at epoch 2")
		_, err = stage(t, c, stageReq(unique("att"), vol, 1, active))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a superseded holder's re-Stage is STALE_EPOCH", func(t *testing.T) {
		c, vol := client(t), unique("vol")
		old := stageReq(unique("att"), vol, 1, active)
		_, err := stage(t, c, old)
		expectOK(t, err, "Stage at epoch 1")
		_, err = stage(t, c, stageReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Stage at epoch 2")
		_, err = stage(t, c, old)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("MIGRATION_TARGET rules", func(t *testing.T) {
		c, vol := client(t), unique("vol")
		// ERI spec §7.3: a node sees only its own holders, so a target with
		// no local holder (the cross-host case) is admitted.
		_, err := stage(t, c, stageReq(unique("att"), unique("vol"), 2, target))
		expectOK(t, err, "Stage target with no local holder")
		src := stageReq(unique("att"), vol, 2, active)
		_, err = stage(t, c, src)
		expectOK(t, err, "Stage active")
		_, err = stage(t, c, stageReq(unique("att"), vol, 2, target))
		expectReason(t, err, eristatus.ReasonModeConflict)
		_, err = stage(t, c, stageReq(unique("att"), vol, 1, target))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
		dst := stageReq(unique("att"), vol, 3, target)
		_, err = stage(t, c, dst)
		expectOK(t, err, "Stage target")
		_, err = stage(t, c, src)
		expectOK(t, err, "re-Stage active during dual-hold")
		_, err = stage(t, c, dst)
		expectOK(t, err, "re-Stage target during dual-hold")
		_, err = stage(t, c, stageReq(unique("att"), vol, 4, target))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("dual-hold, then Promote, then the old holder is STALE_EPOCH", func(t *testing.T) {
		c, vol := client(t), unique("vol")
		src := stageReq(unique("att"), vol, 1, active)
		dst := stageReq(unique("att"), vol, 2, target)
		_, err := stage(t, c, src)
		expectOK(t, err, "Stage active")
		_, err = stage(t, c, dst)
		expectOK(t, err, "Stage target")
		_, err = stage(t, c, src)
		expectOK(t, err, "re-Stage active during dual-hold")
		_, err = stage(t, c, dst)
		expectOK(t, err, "re-Stage target during dual-hold")

		promote := &volumenodev1alpha1.PromoteRequest{AttachmentId: dst.GetAttachmentId(), VolumeId: vol, Epoch: 2}
		_, err = c.Promote(t.Context(), promote)
		expectOK(t, err, "Promote")
		_, err = c.Promote(t.Context(), promote)
		expectOK(t, err, "repeated Promote (no-op)")
		_, err = stage(t, c, src)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("Unstage always succeeds", func(t *testing.T) {
		c, vol := client(t), unique("vol")
		_, err := c.Unstage(t.Context(), &volumenodev1alpha1.UnstageRequest{AttachmentId: unique("att"), VolumeId: unique("vol"), Epoch: 1})
		expectOK(t, err, "Unstage of an unknown holder")

		old := stageReq(unique("att"), vol, 1, active)
		_, err = stage(t, c, old)
		expectOK(t, err, "Stage at epoch 1")
		_, err = stage(t, c, stageReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Stage at epoch 2")
		for range 2 {
			_, err = c.Unstage(t.Context(), &volumenodev1alpha1.UnstageRequest{AttachmentId: old.GetAttachmentId(), VolumeId: vol, Epoch: 1})
			expectOK(t, err, "Unstage of a superseded holder")
		}
		_, err = stage(t, c, old)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	noFenceVerbs(t, sd)
}

func stageReq(id, volumeID string, epoch int64, mode corev1alpha1.GrantMode) *volumenodev1alpha1.StageRequest {
	return &volumenodev1alpha1.StageRequest{
		AttachmentId: id,
		VolumeId:     volumeID,
		Epoch:        epoch,
		Mode:         mode,
		Connection: &corev1alpha1.VolumeConnection{
			Driver:     "conformance",
			Handle:     volumeID,
			Credential: []byte("conformance-credential"),
		},
	}
}
