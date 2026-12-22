// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"maps"
	"slices"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// VolumePlugin is a fake VolumePlugin on one host. Its subject is the volume_id
// and its holders are attachment ids. It stages every volume as a block
// device.
type VolumePlugin struct {
	volumepluginv1alpha1.UnimplementedVolumePluginServer
	Identity

	// Authority, when set, enforces host scope on Stage and Promote
	// (core.HostIncarnation); unset, any host is accepted.
	Authority HostAuthority
	// CheckCredential, when set, is what the backend answers Stage's
	// credential with (VolumeRuntime.CheckCredential); unset, any is
	// accepted.
	CheckCredential func(attachmentID string, credential []byte) error

	mu       sync.Mutex
	tracker  *subject.Tracker
	staged   map[string]*volumeStage
	released map[string]released
}

type volumeStage struct {
	req  *volumepluginv1alpha1.StageRequest
	resp *volumepluginv1alpha1.StageResponse
}

// NewVolumePlugin returns an empty fake VolumePlugin.
func NewVolumePlugin() *VolumePlugin {
	return &VolumePlugin{
		tracker:  subject.NewTracker(subject.NodeTier),
		staged:   map[string]*volumeStage{},
		released: map[string]released{},
		Identity: Identity{
			Provider: provider,
			Services: []string{volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName},
			// An unstaged attachment id is never staged again (the tracker).
			Capabilities: map[string]string{"eri.ectobase.dev/safe-retry": "Stage", "eri.ectobase.dev/volume-drivers": "fake"},
		},
	}
}

// Register installs the fake and its Identity on s.
func (f *VolumePlugin) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	volumepluginv1alpha1.RegisterVolumePluginServer(s, f)
}

func (f *VolumePlugin) Stage(ctx context.Context, req *volumepluginv1alpha1.StageRequest) (*volumepluginv1alpha1.StageResponse, error) {
	if req.GetAttachmentId() == "" || req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Stage needs an attachment_id and a volume_id")
	}
	if f.Authority != nil {
		if err := f.Authority.AuthorizeHost(ctx, req.GetAttachmentId(), req.GetVolumeId(), req.GetHost()); err != nil {
			return nil, err
		}
	}
	if f.CheckCredential != nil {
		if err := f.CheckCredential(req.GetAttachmentId(), req.GetConnection().GetCredential()); err != nil {
			return nil, err
		}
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
		if !sameGrant(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s is already staged with different content", req.GetAttachmentId())
		}
		return proto.CloneOf(stored.resp), nil
	}

	resp := &volumepluginv1alpha1.StageResponse{
		Device:    &corev1alpha1.VolumeDevice{Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: "/dev/fake/" + req.GetAttachmentId()}},
		Decrypted: req.GetEncryption() != nil,
	}
	f.staged[req.GetAttachmentId()] = &volumeStage{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

// live returns the volume and epoch attachment id stages.
func (f *VolumePlugin) live(id string) (string, int64, bool) {
	s, ok := f.staged[id]
	if !ok {
		return "", 0, false
	}
	return s.req.GetVolumeId(), s.req.GetEpoch(), true
}

func (f *VolumePlugin) Promote(ctx context.Context, req *volumepluginv1alpha1.PromoteRequest) (*volumepluginv1alpha1.PromoteResponse, error) {
	if f.Authority != nil {
		if err := f.Authority.AuthorizeHost(ctx, req.GetAttachmentId(), req.GetVolumeId(), req.GetHost()); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if volumeID != req.GetVolumeId() || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s stages volume %s at epoch %d", req.GetAttachmentId(), volumeID, epoch)
	}
	if err := f.tracker.Promote(volumeID, epoch); err != nil {
		return nil, err
	}
	return &volumepluginv1alpha1.PromoteResponse{}, nil
}

// Unstage removes a staging. Like every cleanup verb it never fails.
func (f *VolumePlugin) Unstage(_ context.Context, req *volumepluginv1alpha1.UnstageRequest) (*volumepluginv1alpha1.UnstageResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID := req.GetVolumeId()
	if vol, epoch, ok := f.live(req.GetAttachmentId()); ok {
		volumeID = vol
		delete(f.staged, req.GetAttachmentId())
		f.released[req.GetAttachmentId()] = released{subject: vol, epoch: epoch}
	}
	if volumeID != "" {
		f.tracker.Tombstone(volumeID, req.GetAttachmentId())
	}
	return &volumepluginv1alpha1.UnstageResponse{}, nil
}

// AttachmentIDs returns the ids of the attachments the fake stages, sorted,
// so tests can check what a host still has staged.
func (f *VolumePlugin) AttachmentIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.staged))
}
