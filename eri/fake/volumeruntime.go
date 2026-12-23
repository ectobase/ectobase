// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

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

// The volume states, shorter.
const (
	volumeProvisioning = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING
	volumeReady        = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY
	volumeFailed       = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED
)

// VolumeRuntime is a fake VolumeRuntime. Its subject is the volume_id and its
// holders are attachment ids. Every connection it publishes uses driver
// "fake" and the volume id as handle; its credential comes from
// AuthorizeHost.
//
// It imports an OCI source by waiting: a volume created with a source is
// PROVISIONING until ImportDelay after its first CreateVolume, which always
// answers PROVISIONING, and READY after that. Test knobs shape an import:
// SetSourceSize makes a source too large for a volume (SOURCE_TOO_LARGE at
// create), and FailImport makes the imports of a reference end FAILED.
// FailFence makes the Fences of a volume fail.
// Source shows what a volume was created from, credentials included. It
// publishes only a READY volume, and expands none that is PROVISIONING.
// Without oci-disk in its volume-sources capability (SetCapability), it
// refuses every source with UNSUPPORTED.
type VolumeRuntime struct {
	volumeruntimev1alpha1.UnimplementedVolumeRuntimeServer
	Identity

	// Hosts is the provider's host-scoped state: its bindings, its
	// readiness per host, its incidents and its declaration. AssessHosts
	// reports from it, Publish and Promote refuse a volume an incident
	// covers, AuthorizeHost checks against it and records its bindings
	// there, and a VolumePlugin may take it as its Authority.
	Hosts *Bindings

	// ImportDelay is how long a sourced volume stays PROVISIONING after its
	// first CreateVolume. Zero: READY from the next call on. Set it before
	// the fake serves, or through SetImportDelay.
	ImportDelay time.Duration

	mu           sync.Mutex
	tracker      *subject.Tracker
	volumes      map[string]*fakeVolume
	publications map[string]*volumePublication
	released     map[string]released
	// authorizations are the attachments' host bindings; heldRevocations
	// are the attachments HoldRevocation holds.
	authorizations  map[string]*hostAuthorization
	heldRevocations map[string]bool
	// unpublished are the Unpublish calls' holder_released, by attachment:
	// true once any call carried it.
	unpublished map[string]bool
	// sourceSizes are the disk sizes SetSourceSize recorded, by reference.
	sourceSizes map[string]int64
	// failures are the import outcomes FailImport recorded, by reference.
	failures map[string]importFailure
	// fenced are the host addresses of every Fence, by volume.
	fenced fencedAddresses
	// fenceErrs are the errors FailFence recorded, by volume.
	fenceErrs map[string]error
}

type fakeVolume struct {
	// requested is the size CreateVolume asked for; size is the current size.
	requested, size int64
	// source is what CreateVolume asked to import, credentials included;
	// nil for an empty volume.
	source *volumeruntimev1alpha1.VolumeSource
	// state is the volume's state. A PROVISIONING volume settles at settle,
	// READY, or FAILED with failure.
	state   volumeruntimev1alpha1.VolumeState
	settle  time.Time
	failure *importFailure
	// message and reason explain the state.
	message, reason string
}

// importFailure is how FailImport makes an import end: FAILED with reason
// (an ERI reason, or "") and message.
type importFailure struct {
	reason, message string
}

// refresh settles a PROVISIONING volume whose import is due.
func (v *fakeVolume) refresh(now time.Time) {
	if v.state != volumeProvisioning || now.Before(v.settle) {
		return
	}
	if v.failure != nil {
		v.state, v.reason, v.message = volumeFailed, v.failure.reason, v.failure.message
		return
	}
	v.state, v.message = volumeReady, ""
}

type volumePublication struct {
	req  *volumeruntimev1alpha1.PublishRequest
	resp *volumeruntimev1alpha1.PublishResponse
}

// NewVolumeRuntime returns an empty fake VolumeRuntime.
func NewVolumeRuntime() *VolumeRuntime {
	return &VolumeRuntime{
		Hosts:        NewBindings(),
		tracker:      subject.NewTracker(subject.BackendTier),
		volumes:      map[string]*fakeVolume{},
		publications: map[string]*volumePublication{},
		released:     map[string]released{},

		authorizations:  map[string]*hostAuthorization{},
		heldRevocations: map[string]bool{},

		unpublished: map[string]bool{},
		sourceSizes: map[string]int64{},
		failures:    map[string]importFailure{},
		fenceErrs:   map[string]error{},
		Identity: Identity{
			Provider: provider,
			Services: []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName},
			Capabilities: map[string]string{
				"eri.ectobase.dev/volume-drivers": "fake",
				"eri.ectobase.dev/volume-sources": "oci-disk",
			},
		},
	}
}

// Register installs the fake and its Identity on s.
func (f *VolumeRuntime) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	volumeruntimev1alpha1.RegisterVolumeRuntimeServer(s, f)
}

func volumeInfo(id string, v *fakeVolume) *volumeruntimev1alpha1.VolumeInfo {
	return &volumeruntimev1alpha1.VolumeInfo{VolumeId: id, SizeBytes: v.size, State: v.state, Message: v.message, Reason: v.reason}
}

// sameSource reports whether two sources name the same artifact. Their
// credentials are not part of a source's identity: they rotate.
func sameSource(a, b *volumeruntimev1alpha1.VolumeSource) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	if a == nil {
		return true
	}
	strip := func(s *volumeruntimev1alpha1.VolumeSource) *volumeruntimev1alpha1.VolumeSource {
		s = proto.CloneOf(s)
		if oci := s.GetOci(); oci != nil {
			oci.RegistryAuth = nil
		}
		return s
	}
	return proto.Equal(strip(a), strip(b))
}

func (f *VolumeRuntime) CreateVolume(_ context.Context, req *volumeruntimev1alpha1.CreateVolumeRequest) (*volumeruntimev1alpha1.CreateVolumeResponse, error) {
	if req.GetVolumeId() == "" || req.GetSizeBytes() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "CreateVolume needs a volume_id and a positive size_bytes")
	}
	src := req.GetSource()
	if src != nil && !f.importsOCI() {
		return nil, eristatus.Unsupported("volume sources are not imported: eri.ectobase.dev/volume-sources does not list oci-disk")
	}
	if src != nil && src.GetOci().GetReference() == "" {
		return nil, status.Error(codes.InvalidArgument, "a source needs an OCI image with a reference")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	v, ok := f.volumes[req.GetVolumeId()]
	if ok {
		if v.requested != req.GetSizeBytes() {
			return nil, eristatus.Conflict("volume %s already exists with size %d", req.GetVolumeId(), v.requested)
		}
		if !sameSource(v.source, src) {
			return nil, eristatus.Conflict("volume %s already exists with another source", req.GetVolumeId())
		}
		v.refresh(now)
		return &volumeruntimev1alpha1.CreateVolumeResponse{Volume: volumeInfo(req.GetVolumeId(), v)}, nil
	}
	v = &fakeVolume{requested: req.GetSizeBytes(), size: req.GetSizeBytes(), state: volumeReady}
	if src != nil {
		ref := src.GetOci().GetReference()
		if n, known := f.sourceSizes[ref]; known && n > req.GetSizeBytes() {
			return nil, eristatus.SourceTooLarge("the disk at %s is %d bytes, more than the volume's %d", ref, n, req.GetSizeBytes())
		}
		v.source = proto.CloneOf(src)
		v.state, v.settle, v.message = volumeProvisioning, now.Add(f.ImportDelay), "importing "+ref
		if failure, failing := f.failures[ref]; failing {
			v.failure = &failure
		}
	}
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
	v.refresh(time.Now())
	if v.state == volumeProvisioning {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s is still being imported", req.GetVolumeId())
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
	if id := f.Hosts.VolumeRestricted(req.GetVolumeId()); id != "" {
		return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonIntegrityIncident, "integrity incident %s covers volume %s: no new access", id, req.GetVolumeId())
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.volumes[req.GetVolumeId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.GetVolumeId())
	}
	v.refresh(time.Now())
	if v.state != volumeReady {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s is %v, not READY", req.GetVolumeId(), v.state)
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
		Driver: "fake",
		Handle: req.GetVolumeId(),
	}}
	f.publications[req.GetAttachmentId()] = &volumePublication{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

// Unpublish revokes a publication and its credential. Like every cleanup verb it never fails.
func (f *VolumeRuntime) Unpublish(_ context.Context, req *volumeruntimev1alpha1.UnpublishRequest) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID := req.GetVolumeId()
	f.unpublished[req.GetAttachmentId()] = f.unpublished[req.GetAttachmentId()] || req.GetHolderReleased()
	if vol, epoch, ok := f.live(req.GetAttachmentId()); ok {
		volumeID = vol
		delete(f.publications, req.GetAttachmentId())
		delete(f.authorizations, req.GetAttachmentId())
		f.Hosts.Unbind(req.GetAttachmentId())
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
	if id := f.Hosts.VolumeRestricted(req.GetVolumeId()); id != "" {
		return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonIntegrityIncident, "integrity incident %s covers volume %s: no promotion", id, req.GetVolumeId())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if volumeID != req.GetVolumeId() || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is published for volume %s at epoch %d", req.GetAttachmentId(), volumeID, epoch)
	}
	if _, _, live := f.live(req.GetAttachmentId()); live {
		// Its epoch first: a superseded or fenced holder stays that,
		// whatever its binding.
		if err := f.tracker.Use(volumeID, req.GetAttachmentId(), epoch); err != nil {
			return nil, err
		}
		if err := f.promotable(req.GetAttachmentId(), req); err != nil {
			return nil, err
		}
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
	f.mu.Lock()
	refusal := f.fenceErrs[req.GetVolumeId()]
	f.mu.Unlock()
	if refusal != nil {
		return nil, refusal
	}
	if err := f.tracker.Fence(req.GetVolumeId(), req.GetUpToEpoch()); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.fenced.record(req.GetVolumeId(), req.GetHostAddresses())
	f.mu.Unlock()
	return &volumeruntimev1alpha1.FenceResponse{}, nil
}

// FencedHostAddresses returns, sorted, every host address a Fence of volume
// id carried (FenceRequest host_addresses): the fake records them, as it has
// no clients at addresses to cut off.
func (f *VolumeRuntime) FencedHostAddresses(id string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fenced.of(id)
}

// Unfence changes nothing: the watermark never lowers, and the fake cuts off
// no addresses.
func (f *VolumeRuntime) Unfence(_ context.Context, req *volumeruntimev1alpha1.UnfenceRequest) (*volumeruntimev1alpha1.UnfenceResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Unfence needs a volume_id")
	}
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

// SetImportDelay replaces ImportDelay; it is safe while the fake serves. It
// applies to the volumes created from now on.
func (f *VolumeRuntime) SetImportDelay(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ImportDelay = d
}

// SetSourceSize records that the disk at reference is bytes large: a
// CreateVolume of a smaller volume from it is refused with SOURCE_TOO_LARGE.
func (f *VolumeRuntime) SetSourceSize(reference string, bytes int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sourceSizes[reference] = bytes
}

// FailImport makes every import of reference that starts from now on end
// FAILED, with reason and message: SOURCE_TOO_LARGE, SOURCE_INVALID (a
// source that is no acceptable disk), or "" for one that cannot be pulled.
func (f *VolumeRuntime) FailImport(reference, reason, message string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures[reference] = importFailure{reason: reason, message: message}
}

// FailFence makes every Fence of volume id fail with err and fence nothing,
// as a backend that cannot keep the exclusion does; a nil err lets it fence
// again.
func (f *VolumeRuntime) FailFence(id string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.fenceErrs, id)
		return
	}
	f.fenceErrs[id] = err
}

// Source returns the source volume id was created with, credentials
// included, or nil for an unknown or empty volume.
func (f *VolumeRuntime) Source(id string) *volumeruntimev1alpha1.VolumeSource {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.volumes[id]
	if !ok || v.source == nil {
		return nil
	}
	return proto.CloneOf(v.source)
}

// importsOCI reports whether the fake advertises oci-disk in
// eri.ectobase.dev/volume-sources.
func (f *VolumeRuntime) importsOCI() bool {
	for kind := range strings.SplitSeq(f.capability("eri.ectobase.dev/volume-sources"), ",") {
		if strings.TrimSpace(kind) == "oci-disk" {
			return true
		}
	}
	return false
}

// AssessHosts reports the provider's readiness per host (Hosts).
func (f *VolumeRuntime) AssessHosts(_ context.Context, req *volumeruntimev1alpha1.AssessHostsRequest) (*volumeruntimev1alpha1.AssessHostsResponse, error) {
	return &volumeruntimev1alpha1.AssessHostsResponse{Hosts: f.Hosts.Assess(req.GetHosts())}, nil
}

// Unpublished reports whether attachment id was unpublished, and whether
// any of its Unpublish calls carried holder_released.
func (f *VolumeRuntime) Unpublished(id string) (unpublished, holderReleased bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	holderReleased, unpublished = f.unpublished[id]
	return unpublished, holderReleased
}
