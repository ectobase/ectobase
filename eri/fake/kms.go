// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	kmsv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/kms/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// fakeKeyVersion is the only key version the fake KeyManagement wraps with.
const fakeKeyVersion = "v1"

// KeyManagement is a fake KeyManagement. It "wraps" a key by XOR with the
// key_id bytes, which is reversible and not secure. UnwrapKey's subject is
// the volume_id and its holders are attachment ids.
type KeyManagement struct {
	kmsv1alpha1.UnimplementedKeyManagementServer
	Identity

	mu       sync.Mutex
	tracker  *subject.Tracker
	unwraps  map[string]*kmsv1alpha1.UnwrapKeyRequest
	released map[string]released
}

// NewKeyManagement returns an empty fake KeyManagement.
func NewKeyManagement() *KeyManagement {
	return &KeyManagement{
		tracker:  subject.NewTracker(subject.BackendTier),
		unwraps:  map[string]*kmsv1alpha1.UnwrapKeyRequest{},
		released: map[string]released{},
		Identity: Identity{
			Provider: provider,
			Services: []string{kmsv1alpha1.KeyManagement_ServiceDesc.ServiceName},
		},
	}
}

// Register installs the fake and its Identity on s.
func (f *KeyManagement) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	kmsv1alpha1.RegisterKeyManagementServer(s, f)
}

// xorKey XORs data with the repeated key bytes; it is its own inverse.
func xorKey(key string, data []byte) []byte {
	out := make([]byte, len(data))
	for i, b := range data {
		out[i] = b ^ key[i%len(key)]
	}
	return out
}

func (f *KeyManagement) WrapKey(_ context.Context, req *kmsv1alpha1.WrapKeyRequest) (*kmsv1alpha1.WrapKeyResponse, error) {
	if req.GetKeyId() == "" || req.GetVolumeId() == "" || len(req.GetPlaintext()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "WrapKey needs a key_id, a volume_id, and a plaintext")
	}
	return &kmsv1alpha1.WrapKeyResponse{WrappedKey: xorKey(req.GetKeyId(), req.GetPlaintext()), KeyVersion: fakeKeyVersion}, nil
}

func (f *KeyManagement) UnwrapKey(_ context.Context, req *kmsv1alpha1.UnwrapKeyRequest) (*kmsv1alpha1.UnwrapKeyResponse, error) {
	if req.GetKeyId() == "" || req.GetVolumeId() == "" || req.GetAttachmentId() == "" {
		return nil, status.Error(codes.InvalidArgument, "UnwrapKey needs a key_id, a volume_id, and an attachment_id")
	}
	if req.GetKeyVersion() != fakeKeyVersion {
		return nil, status.Errorf(codes.InvalidArgument, "key %s has no version %q", req.GetKeyId(), req.GetKeyVersion())
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	stored, exists := f.unwraps[req.GetAttachmentId()]
	if exists && stored.GetVolumeId() != req.GetVolumeId() {
		return nil, eristatus.Conflict("attachment %s already holds the key of volume %s", req.GetAttachmentId(), stored.GetVolumeId())
	}
	if err := f.tracker.Acquire(req.GetVolumeId(), req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists && !sameGrant(stored, req) {
		return nil, eristatus.Conflict("attachment %s already unwrapped a different key", req.GetAttachmentId())
	}
	if !exists {
		f.unwraps[req.GetAttachmentId()] = proto.CloneOf(req)
	}
	return &kmsv1alpha1.UnwrapKeyResponse{Plaintext: xorKey(req.GetKeyId(), req.GetWrappedKey())}, nil
}

// live returns the volume and epoch attachment id holds a key at.
func (f *KeyManagement) live(id string) (string, int64, bool) {
	u, ok := f.unwraps[id]
	return u.GetVolumeId(), u.GetEpoch(), ok
}

func (f *KeyManagement) Promote(_ context.Context, req *kmsv1alpha1.PromoteRequest) (*kmsv1alpha1.PromoteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if volumeID != req.GetVolumeId() || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s holds the key of volume %s at epoch %d", req.GetAttachmentId(), volumeID, epoch)
	}
	if err := f.tracker.Promote(volumeID, epoch); err != nil {
		return nil, err
	}
	return &kmsv1alpha1.PromoteResponse{}, nil
}

// ReleaseKey retires a key holder. Like every cleanup verb it never fails.
func (f *KeyManagement) ReleaseKey(_ context.Context, req *kmsv1alpha1.ReleaseKeyRequest) (*kmsv1alpha1.ReleaseKeyResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID := req.GetVolumeId()
	if u, ok := f.unwraps[req.GetAttachmentId()]; ok {
		volumeID = u.GetVolumeId()
		delete(f.unwraps, req.GetAttachmentId())
		f.released[req.GetAttachmentId()] = released{subject: volumeID, epoch: u.GetEpoch()}
	}
	if volumeID != "" {
		f.tracker.Release(volumeID, req.GetAttachmentId())
	}
	return &kmsv1alpha1.ReleaseKeyResponse{}, nil
}

func (f *KeyManagement) Fence(_ context.Context, req *kmsv1alpha1.FenceRequest) (*kmsv1alpha1.FenceResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Fence needs a volume_id")
	}
	if err := f.tracker.Fence(req.GetVolumeId(), req.GetUpToEpoch()); err != nil {
		return nil, err
	}
	return &kmsv1alpha1.FenceResponse{}, nil
}

// Unfence changes nothing: the watermark never lowers.
func (f *KeyManagement) Unfence(_ context.Context, req *kmsv1alpha1.UnfenceRequest) (*kmsv1alpha1.UnfenceResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Unfence needs a volume_id")
	}
	return &kmsv1alpha1.UnfenceResponse{}, nil
}
