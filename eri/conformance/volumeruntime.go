// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// volumeSize is the size conformance volumes are created with. It is a whole
// GiB, so backends that round sizes up still return it.
const volumeSize = 1 << 30

// VolumeRuntime checks a VolumeRuntime endpoint against ERI spec §3.
func VolumeRuntime(t *testing.T, dial Dialer) {
	sd := volumeruntimev1alpha1.File_ectobase_eri_volumeruntime_v1alpha1_volumeruntime_proto.Services().ByName("VolumeRuntime")
	Identity(t, dial, string(sd.FullName()))

	const (
		active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	)
	client := func(t *testing.T) volumeruntimev1alpha1.VolumeRuntimeClient {
		return volumeruntimev1alpha1.NewVolumeRuntimeClient(dial(t))
	}
	// newVolume creates a volume no other subtest uses and returns its id.
	newVolume := func(t *testing.T, c volumeruntimev1alpha1.VolumeRuntimeClient) string {
		t.Helper()
		id := unique("vol")
		_, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: id, SizeBytes: volumeSize})
		expectOK(t, err, "CreateVolume")
		return id
	}
	publish := func(t *testing.T, c volumeruntimev1alpha1.VolumeRuntimeClient, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
		t.Helper()
		resp, err := c.Publish(t.Context(), req)
		if err == nil && resp.GetConnection() == nil {
			t.Fatalf("Publish returned no connection (%v)", resp)
		}
		return resp, err
	}
	unpublish := func(t *testing.T, c volumeruntimev1alpha1.VolumeRuntimeClient, req *volumeruntimev1alpha1.PublishRequest) error {
		t.Helper()
		_, err := c.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{
			AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch(),
		})
		return err
	}
	checkVolume := func(t *testing.T, info *volumeruntimev1alpha1.VolumeInfo, id string, size int64, what string) {
		t.Helper()
		if info.GetVolumeId() != id {
			t.Fatalf("%s returned volume %q, want %q", what, info.GetVolumeId(), id)
		}
		if info.GetSizeBytes() < size {
			t.Fatalf("%s returned size %d, want at least %d", what, info.GetSizeBytes(), size)
		}
	}

	t.Run("CreateVolume is idempotent", func(t *testing.T) {
		c, id := client(t), unique("vol")
		req := &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: id, SizeBytes: volumeSize}
		first, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume")
		checkVolume(t, first.GetVolume(), id, volumeSize, "CreateVolume")
		second, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "repeated CreateVolume")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated CreateVolume returned %v, want the first response %v", second, first)
		}
	})

	t.Run("CreateVolume with the same id and a different size is CONFLICT", func(t *testing.T) {
		c := client(t)
		id := newVolume(t, c)
		_, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: id, SizeBytes: 2 * volumeSize})
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("ExpandVolume grows a volume", func(t *testing.T) {
		c := client(t)
		id := newVolume(t, c)
		for _, size := range []int64{2 * volumeSize, 2 * volumeSize} {
			resp, err := c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: size})
			expectOK(t, err, "ExpandVolume")
			checkVolume(t, resp.GetVolume(), id, size, "ExpandVolume")
		}
	})

	t.Run("ExpandVolume never shrinks a volume", func(t *testing.T) {
		c := client(t)
		id := newVolume(t, c)
		_, err := c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: volumeSize / 2})
		expectCode(t, err, codes.InvalidArgument, "ExpandVolume to a smaller size")
	})

	t.Run("ExpandVolume of an unknown volume is NotFound", func(t *testing.T) {
		_, err := client(t).ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: unique("vol"), SizeBytes: volumeSize})
		expectCode(t, err, codes.NotFound, "ExpandVolume of an unknown volume")
	})

	t.Run("Publish of an unknown volume is NotFound", func(t *testing.T) {
		_, err := client(t).Publish(t.Context(), publishReq(unique("att"), unique("vol"), 1, active))
		expectCode(t, err, codes.NotFound, "Publish of an unknown volume")
	})

	t.Run("Publish is idempotent", func(t *testing.T) {
		c := client(t)
		req := publishReq(unique("att"), newVolume(t, c), 1, active)
		first, err := publish(t, c, req)
		expectOK(t, err, "Publish")
		second, err := publish(t, c, req)
		expectOK(t, err, "repeated Publish")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated Publish returned %v, want the first response %v", second, first)
		}
	})

	t.Run("Publish with the same id at a different epoch is CONFLICT", func(t *testing.T) {
		c, id := client(t), unique("att")
		vol := newVolume(t, c)
		_, err := publish(t, c, publishReq(id, vol, 1, active))
		expectOK(t, err, "Publish")
		_, err = publish(t, c, publishReq(id, vol, 2, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Publish with the same id and different content is CONFLICT", func(t *testing.T) {
		c := client(t)
		req := publishReq(unique("att"), newVolume(t, c), 1, active)
		_, err := publish(t, c, req)
		expectOK(t, err, "Publish")
		changed := proto.CloneOf(req)
		changed.ReadOnly = !changed.ReadOnly
		_, err = publish(t, c, changed)
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Publish of a second holder at the active epoch is CONFLICT", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		_, err := publish(t, c, publishReq(unique("att"), vol, 1, active))
		expectOK(t, err, "Publish")
		_, err = publish(t, c, publishReq(unique("att"), vol, 1, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Publish below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		_, err := publish(t, c, publishReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Publish at epoch 2")
		_, err = publish(t, c, publishReq(unique("att"), vol, 1, active))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a superseded holder's re-Publish is STALE_EPOCH", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		old := publishReq(unique("att"), vol, 1, active)
		_, err := publish(t, c, old)
		expectOK(t, err, "Publish at epoch 1")
		_, err = publish(t, c, publishReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Publish at epoch 2")
		_, err = publish(t, c, old)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET at the active epoch is MODE_CONFLICT", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		_, err := publish(t, c, publishReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Publish active")
		_, err = publish(t, c, publishReq(unique("att"), vol, 2, target))
		expectReason(t, err, eristatus.ReasonModeConflict)
	})

	t.Run("a MIGRATION_TARGET below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		_, err := publish(t, c, publishReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Publish active")
		_, err = publish(t, c, publishReq(unique("att"), vol, 1, target))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET with no active holder is MODE_CONFLICT", func(t *testing.T) {
		c := client(t)
		_, err := publish(t, c, publishReq(unique("att"), newVolume(t, c), 2, target))
		expectReason(t, err, eristatus.ReasonModeConflict)
	})

	t.Run("a second MIGRATION_TARGET is CONFLICT", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		_, err := publish(t, c, publishReq(unique("att"), vol, 1, active))
		expectOK(t, err, "Publish active")
		_, err = publish(t, c, publishReq(unique("att"), vol, 2, target))
		expectOK(t, err, "Publish target")
		_, err = publish(t, c, publishReq(unique("att"), vol, 3, target))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("dual-hold, then Promote, then the old holder is STALE_EPOCH", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		src := publishReq(unique("att"), vol, 1, active)
		dst := publishReq(unique("att"), vol, 2, target)
		_, err := publish(t, c, src)
		expectOK(t, err, "Publish active")
		_, err = publish(t, c, dst)
		expectOK(t, err, "Publish target")
		_, err = publish(t, c, src)
		expectOK(t, err, "re-Publish active during dual-hold")
		_, err = publish(t, c, dst)
		expectOK(t, err, "re-Publish target during dual-hold")

		promote := &volumeruntimev1alpha1.PromoteRequest{AttachmentId: dst.GetAttachmentId(), VolumeId: vol, Epoch: 2}
		_, err = c.Promote(t.Context(), promote)
		expectOK(t, err, "Promote")
		_, err = c.Promote(t.Context(), promote)
		expectOK(t, err, "repeated Promote (no-op)")
		_, err = publish(t, c, src)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("each attachment gets its own credential", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		src, err := publish(t, c, publishReq(unique("att"), vol, 1, active))
		expectOK(t, err, "Publish active")
		dst, err := publish(t, c, publishReq(unique("att"), vol, 2, target))
		expectOK(t, err, "Publish target")
		if bytes.Equal(src.GetConnection().GetCredential(), dst.GetConnection().GetCredential()) {
			t.Fatalf("two attachments of volume %s got the same credential %q", vol, src.GetConnection().GetCredential())
		}
	})

	t.Run("Unpublish always succeeds", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		expectOK(t, unpublish(t, c, publishReq(unique("att"), unique("vol"), 1, active)), "Unpublish of an unknown holder")

		old := publishReq(unique("att"), vol, 1, active)
		_, err := publish(t, c, old)
		expectOK(t, err, "Publish at epoch 1")
		_, err = publish(t, c, publishReq(unique("att"), vol, 2, active))
		expectOK(t, err, "Publish at epoch 2")
		for range 2 {
			expectOK(t, unpublish(t, c, old), "Unpublish of a superseded holder")
		}
		_, err = publish(t, c, old)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("DeleteVolume is refused while the volume is published", func(t *testing.T) {
		c := client(t)
		vol := newVolume(t, c)
		req := publishReq(unique("att"), vol, 1, active)
		_, err := publish(t, c, req)
		expectOK(t, err, "Publish")
		_, err = c.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
		expectCode(t, err, codes.FailedPrecondition, "DeleteVolume of a published volume")

		expectOK(t, unpublish(t, c, req), "Unpublish")
		for range 2 {
			_, err = c.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
			expectOK(t, err, "DeleteVolume after Unpublish")
		}
	})

	t.Run("DeleteVolume of an unknown volume succeeds", func(t *testing.T) {
		_, err := client(t).DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: unique("vol")})
		expectOK(t, err, "DeleteVolume of an unknown volume")
	})

	fenceRows(t, fencing[string]{
		verb: "Publish",
		newSubject: func(t *testing.T) string {
			return newVolume(t, client(t))
		},
		acquire: func(t *testing.T, vol, id string, epoch int64) error {
			_, err := publish(t, client(t), publishReq(id, vol, epoch, active))
			return err
		},
		fence: func(t *testing.T, vol string, upTo int64) error {
			_, err := client(t).Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: upTo, Reason: "conformance"})
			return err
		},
		unfence: func(t *testing.T, vol string) error {
			_, err := client(t).Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: vol})
			return err
		},
	})
}

func publishReq(id, volumeID string, epoch int64, mode corev1alpha1.GrantMode) *volumeruntimev1alpha1.PublishRequest {
	return &volumeruntimev1alpha1.PublishRequest{AttachmentId: id, VolumeId: volumeID, Epoch: epoch, Mode: mode}
}
