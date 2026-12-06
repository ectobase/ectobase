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
	released     map[string]released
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
	return &VolumeRuntime{
		tracker:      subject.NewTracker(subject.BackendTier),
		volumes:      map[string]*fakeVolume{},
		publications: map[string]*volumePublication{},
		released:     map[string]released{},
		Identity: Identity{
			Provider:     provider,
			Services:     []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName},
			Capabilities: map[string]string{"eri.ectobase.dev/volume-drivers": "fake"},
		},
	}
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
			return nil, eristatus.InUse("volume %s is still published to attachment %s", req.GetVolumeId(), id)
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
		if !sameGrant(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s is already published with different content", req.GetAttachmentId())
		}
		return proto.CloneOf(stored.resp), nil
	}

	resp := &volumeruntimev1alpha1.PublishResponse{Connection: &corev1alpha1.VolumeConnection{
		Driver:     "fake",
		Handle:     req.GetVolumeId(),
		Credential: []byte(req.GetAttachmentId()),
	}}
	f.publications[req.GetAttachmentId()] = &volumePublication{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

// Unpublish revokes a publication. Like every cleanup verb it never fails.
func (f *VolumeRuntime) Unpublish(_ context.Context, req *volumeruntimev1alpha1.UnpublishRequest) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID := req.GetVolumeId()
	if vol, epoch, ok := f.live(req.GetAttachmentId()); ok {
		volumeID = vol
		delete(f.publications, req.GetAttachmentId())
		f.released[req.GetAttachmentId()] = released{subject: vol, epoch: epoch}
	}
	if volumeID != "" {
		f.tracker.Release(volumeID, req.GetAttachmentId())
	}
	return &volumeruntimev1alpha1.UnpublishResponse{}, nil
}

// live returns the volume and epoch attachment id is published for.
func (f *VolumeRuntime) live(id string) (string, int64, bool) {
	p, ok := f.publications[id]
	if !ok {
		return "", 0, false
	}
	return p.req.GetVolumeId(), p.req.GetEpoch(), true
}

func (f *VolumeRuntime) Promote(_ context.Context, req *volumeruntimev1alpha1.PromoteRequest) (*volumeruntimev1alpha1.PromoteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if volumeID != req.GetVolumeId() || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is published for volume %s at epoch %d", req.GetAttachmentId(), volumeID, epoch)
	}
	if err := f.tracker.Promote(volumeID, epoch); err != nil {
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

// VolumeIDs returns the ids of the volumes the fake holds, sorted, so tests
// can check that a backend ends empty.
func (f *VolumeRuntime) VolumeIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.volumes))
}

// AttachmentIDs returns the ids of the attachments the fake publishes, sorted.
func (f *VolumeRuntime) AttachmentIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.publications))
}

// Usable reports whether attachment id may still act on its volume: it is
// published, and neither superseded by a later epoch nor fenced. Tests use
// it to check that no two holders can use a volume at once, even while a
// fenced holder's machine still has the disk plugged.
func (f *VolumeRuntime) Usable(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	vol, epoch, ok := f.live(id)
	return ok && f.tracker.Use(vol, id, epoch) == nil
}
