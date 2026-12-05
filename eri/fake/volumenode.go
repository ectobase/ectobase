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
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// VolumeNode is a fake VolumeNode. Its subject is the volume_id and its
// holders are attachment ids. It stages every volume as a block device.
type VolumeNode struct {
	volumenodev1alpha1.UnimplementedVolumeNodeServer
	Identity

	mu      sync.Mutex
	tracker *subject.Tracker
	staged  map[string]*volumeStage
}

type volumeStage struct {
	req  *volumenodev1alpha1.StageRequest
	resp *volumenodev1alpha1.StageResponse
}

// NewVolumeNode returns an empty fake VolumeNode.
func NewVolumeNode() *VolumeNode {
	return &VolumeNode{tracker: subject.NewTracker(subject.NodeTier), Identity: Identity{
		Provider: provider,
		Services: []string{volumenodev1alpha1.VolumeNode_ServiceDesc.ServiceName},
	}}
}

// Register installs the fake and its Identity on s.
func (f *VolumeNode) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	volumenodev1alpha1.RegisterVolumeNodeServer(s, f)
}

func (f *VolumeNode) Stage(_ context.Context, req *volumenodev1alpha1.StageRequest) (*volumenodev1alpha1.StageResponse, error) {
	if req.GetAttachmentId() == "" || req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Stage needs an attachment_id and a volume_id")
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	stored, exists := f.staged[req.GetAttachmentId()]
	if exists && stored.req.GetVolumeId() != req.GetVolumeId() {
		return nil, eristatus.Conflict("attachment %s already stages volume %s", req.GetAttachmentId(), stored.req.GetVolumeId())
	}
	if err := f.tracker.Acquire(req.GetVolumeId(), req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists {
		if !proto.Equal(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s is already staged with different content", req.GetAttachmentId())
		}
		return proto.CloneOf(stored.resp), nil
	}

	resp := &volumenodev1alpha1.StageResponse{
		Device:    &corev1alpha1.VolumeDevice{Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: "/dev/fake/" + req.GetAttachmentId()}},
		Decrypted: req.GetEncryption() != nil,
	}
	if f.staged == nil {
		f.staged = map[string]*volumeStage{}
	}
	f.staged[req.GetAttachmentId()] = &volumeStage{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

func (f *VolumeNode) Promote(_ context.Context, req *volumenodev1alpha1.PromoteRequest) (*volumenodev1alpha1.PromoteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.staged[req.GetAttachmentId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "attachment %s not found", req.GetAttachmentId())
	}
	if s.req.GetVolumeId() != req.GetVolumeId() || s.req.GetEpoch() != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is staged for another volume or epoch", req.GetAttachmentId())
	}
	if err := f.tracker.Promote(req.GetVolumeId(), req.GetEpoch()); err != nil {
		return nil, err
	}
	return &volumenodev1alpha1.PromoteResponse{}, nil
}

func (f *VolumeNode) Unstage(_ context.Context, req *volumenodev1alpha1.UnstageRequest) (*volumenodev1alpha1.UnstageResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID := req.GetVolumeId()
	if s, ok := f.staged[req.GetAttachmentId()]; ok {
		volumeID = s.req.GetVolumeId()
		delete(f.staged, req.GetAttachmentId())
	}
	if volumeID != "" {
		f.tracker.Release(volumeID, req.GetAttachmentId())
	}
	return &volumenodev1alpha1.UnstageResponse{}, nil
}
