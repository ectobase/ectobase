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
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// VolumeRuntime is a fake VolumeRuntime. Its subject is the volume_id and its
// holders are attachment ids. Every connection it publishes uses driver
// "fake", the volume id as handle, and the attachment id as credential.
type VolumeRuntime struct {
	volumeruntimev1alpha1.UnimplementedVolumeRuntimeServer
	Identity

	mu           sync.Mutex
	tracker      *subject.Tracker
	volumes      map[string]*fakeVolume
	publications map[string]*volumePublication
}

type fakeVolume struct {
	// requested is the size CreateVolume asked for; size is the current size.
	requested, size int64
}

type volumePublication struct {
	req  *volumeruntimev1alpha1.PublishRequest
	resp *volumeruntimev1alpha1.PublishResponse
}

// NewVolumeRuntime returns an empty fake VolumeRuntime.
func NewVolumeRuntime() *VolumeRuntime {
	return &VolumeRuntime{tracker: subject.NewTracker(subject.BackendTier), Identity: Identity{
		Provider: provider,
		Services: []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName},
	}}
}

// Register installs the fake and its Identity on s.
func (f *VolumeRuntime) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	volumeruntimev1alpha1.RegisterVolumeRuntimeServer(s, f)
}

func volumeInfo(id string, v *fakeVolume) *volumeruntimev1alpha1.VolumeInfo {
	return &volumeruntimev1alpha1.VolumeInfo{VolumeId: id, SizeBytes: v.size}
}

func (f *VolumeRuntime) CreateVolume(_ context.Context, req *volumeruntimev1alpha1.CreateVolumeRequest) (*volumeruntimev1alpha1.CreateVolumeResponse, error) {
	if req.GetVolumeId() == "" || req.GetSizeBytes() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "CreateVolume needs a volume_id and a positive size_bytes")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.volumes[req.GetVolumeId()]
	if ok {
		if v.requested != req.GetSizeBytes() {
			return nil, eristatus.Conflict("volume %s already exists with size %d", req.GetVolumeId(), v.requested)
		}
		return &volumeruntimev1alpha1.CreateVolumeResponse{Volume: volumeInfo(req.GetVolumeId(), v)}, nil
	}
	if f.volumes == nil {
		f.volumes = map[string]*fakeVolume{}
	}
	v = &fakeVolume{requested: req.GetSizeBytes(), size: req.GetSizeBytes()}
	f.volumes[req.GetVolumeId()] = v
	return &volumeruntimev1alpha1.CreateVolumeResponse{Volume: volumeInfo(req.GetVolumeId(), v)}, nil
}

func (f *VolumeRuntime) ExpandVolume(_ context.Context, req *volumeruntimev1alpha1.ExpandVolumeRequest) (*volumeruntimev1alpha1.ExpandVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.volumes[req.GetVolumeId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.GetVolumeId())
	}
	if req.GetSizeBytes() < v.size {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s is %d bytes and cannot shrink to %d", req.GetVolumeId(), v.size, req.GetSizeBytes())
	}
	v.size = req.GetSizeBytes()
	return &volumeruntimev1alpha1.ExpandVolumeResponse{Volume: volumeInfo(req.GetVolumeId(), v)}, nil
}

func (f *VolumeRuntime) DeleteVolume(_ context.Context, req *volumeruntimev1alpha1.DeleteVolumeRequest) (*volumeruntimev1alpha1.DeleteVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, p := range f.publications {
		if p.req.GetVolumeId() == req.GetVolumeId() {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s is still published to attachment %s", req.GetVolumeId(), id)
		}
	}
	delete(f.volumes, req.GetVolumeId())
	return &volumeruntimev1alpha1.DeleteVolumeResponse{}, nil
}

func (f *VolumeRuntime) Publish(_ context.Context, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
	if req.GetAttachmentId() == "" || req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Publish needs an attachment_id and a volume_id")
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.volumes[req.GetVolumeId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.GetVolumeId())
	}

	stored, exists := f.publications[req.GetAttachmentId()]
	if exists && stored.req.GetVolumeId() != req.GetVolumeId() {
		return nil, eristatus.Conflict("attachment %s already publishes volume %s", req.GetAttachmentId(), stored.req.GetVolumeId())
	}
	if err := f.tracker.Acquire(req.GetVolumeId(), req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists {
		if !proto.Equal(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s is already published with different content", req.GetAttachmentId())
		}
		return proto.CloneOf(stored.resp), nil
	}

	resp := &volumeruntimev1alpha1.PublishResponse{Connection: &corev1alpha1.VolumeConnection{
		Driver:     "fake",
		Handle:     req.GetVolumeId(),
		Credential: []byte(req.GetAttachmentId()),
	}}
	if f.publications == nil {
		f.publications = map[string]*volumePublication{}
	}
	f.publications[req.GetAttachmentId()] = &volumePublication{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

func (f *VolumeRuntime) Unpublish(_ context.Context, req *volumeruntimev1alpha1.UnpublishRequest) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID := req.GetVolumeId()
	if p, ok := f.publications[req.GetAttachmentId()]; ok {
		volumeID = p.req.GetVolumeId()
		delete(f.publications, req.GetAttachmentId())
	}
	if volumeID != "" {
		f.tracker.Release(volumeID, req.GetAttachmentId())
	}
	return &volumeruntimev1alpha1.UnpublishResponse{}, nil
}

func (f *VolumeRuntime) Promote(_ context.Context, req *volumeruntimev1alpha1.PromoteRequest) (*volumeruntimev1alpha1.PromoteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.publications[req.GetAttachmentId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "attachment %s not found", req.GetAttachmentId())
	}
	if p.req.GetVolumeId() != req.GetVolumeId() || p.req.GetEpoch() != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is published for another volume or epoch", req.GetAttachmentId())
	}
	if err := f.tracker.Promote(req.GetVolumeId(), req.GetEpoch()); err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.PromoteResponse{}, nil
}

func (f *VolumeRuntime) Fence(_ context.Context, req *volumeruntimev1alpha1.FenceRequest) (*volumeruntimev1alpha1.FenceResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Fence needs a volume_id")
	}
	if err := f.tracker.Fence(req.GetVolumeId(), req.GetUpToEpoch()); err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.FenceResponse{}, nil
}

func (f *VolumeRuntime) Unfence(_ context.Context, req *volumeruntimev1alpha1.UnfenceRequest) (*volumeruntimev1alpha1.UnfenceResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Unfence needs a volume_id")
	}
	f.tracker.Unfence(req.GetVolumeId())
	return &volumeruntimev1alpha1.UnfenceResponse{}, nil
}
