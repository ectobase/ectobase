// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"crypto/x509"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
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
// Every verb takes the faults of a backend: HoldCall, FailCall (FailFence is its
// short form for a Fence) and DropAnswers.
// Source shows what a volume was created from, credentials included. It
// publishes only a READY volume, and expands none that is PROVISIONING.
// Without oci-disk in its volume-sources capability (SetCapability), it
// refuses every source with UNSUPPORTED.
//
// It takes delegations (core.Delegation), from its durable records, which
// Restart keeps. Without the delegation capability (SetCapability with an
// empty value) Delegate is Unimplemented, as of a provider from before it.
type VolumeRuntime struct {
	volumeruntimev1alpha1.UnimplementedVolumeRuntimeServer
	Identity
	backendFaults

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
	records      records
	volumes      map[string]*fakeVolume
	publications map[string]*volumePublication
	released     map[string]released
	// authorizations are the attachments' host bindings; heldRevocations
	// are the attachments HoldRevocation holds.
	authorizations  map[string]*hostAuthorization
	heldRevocations map[string]bool
	// excludes is ExcludeWithoutAddresses. excluded are the attachments a
	// Fence that was OK covered: no later one has to exclude their hosts.
	excludes bool
	excluded map[string]bool
	// wanting are the attachments whose Fence still needs their host excluded
	// (HOST_ADDRESSES_REQUIRED), and heldExclusions the volumes HoldExclusion
	// names.
	wanting, heldExclusions map[string]bool
	// heldPromotions are the attachments HoldPromotion names ("": all), and raising those
	// a Promote began to give the right to write and did not finish.
	heldPromotions, raising map[string]bool
	// outcomes is what the hosts said of the attachments that ended.
	outcomes map[string]corev1alpha1.ReleaseOutcome
	// unpublished says whether an Unpublish call carried a statement, by attachment:
	// true once any call carried it.
	unpublished map[string]bool
	// roots is NeedStatements; nil without. clients are those that connected,
	// by name, and disconnected those that ended. fencedOn are the bindings of
	// the attachments whose clients a Fence excluded.
	roots        func(cellUID string) *x509.CertPool
	clients      map[string]*client
	disconnected map[string]bool
	// exclusions is how many clients were ever excluded.
	exclusions int
	fencedOn   map[string]*bound
	// sourceSizes are the disk sizes SetSourceSize recorded, by reference.
	sourceSizes map[string]int64
	// failures are the import outcomes FailImport recorded, by reference.
	failures map[string]importFailure
	// fenced are the host addresses of every Fence, by volume.
	fenced fencedAddresses
	// generations is FenceByGeneration; nil without. overs are the attachments
	// released because their generation had ended.
	generations *Generations
	overs       map[string]bool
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
		records:      records{stored: map[string][]byte{}, writer: true},
		volumes:      map[string]*fakeVolume{},
		publications: map[string]*volumePublication{},
		released:     map[string]released{},

		authorizations:  map[string]*hostAuthorization{},
		heldRevocations: map[string]bool{},
		excluded:        map[string]bool{},

		clients:      map[string]*client{},
		disconnected: map[string]bool{},
		fencedOn:     map[string]*bound{},

		unpublished:    map[string]bool{},
		wanting:        map[string]bool{},
		heldExclusions: map[string]bool{},
		heldPromotions: map[string]bool{},
		raising:        map[string]bool{},
		outcomes:       map[string]corev1alpha1.ReleaseOutcome{},
		sourceSizes:    map[string]int64{},
		failures:       map[string]importFailure{},
		overs:          map[string]bool{},
		Identity: Identity{
			Provider: provider,
			Services: []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName},
			Capabilities: map[string]string{
				"eri.ectobase.dev/volume-drivers": "fake",
				"eri.ectobase.dev/volume-sources": "oci-disk",
				capability.Delegation:             "true",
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
	rec, err := f.records.load(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	if err := rec.Delete(); err != nil {
		return nil, err
	}
	// The record goes with the volume: an unknown one takes no Delegate.
	delete(f.records.stored, req.GetVolumeId())
	delete(f.volumes, req.GetVolumeId())
	return &volumeruntimev1alpha1.DeleteVolumeResponse{}, nil
}

// Delegate records a cell's range of the volume's epochs.
func (f *VolumeRuntime) Delegate(_ context.Context, req *volumeruntimev1alpha1.DelegateRequest) (*volumeruntimev1alpha1.DelegateResponse, error) {
	return serve(&f.backendFaults, "Delegate", req.GetVolumeId(), func() (*volumeruntimev1alpha1.DelegateResponse, error) { return f.delegate(req) })
}

func (f *VolumeRuntime) delegate(req *volumeruntimev1alpha1.DelegateRequest) (*volumeruntimev1alpha1.DelegateResponse, error) {
	if err := f.supportsDelegation(); err != nil {
		return nil, err
	}
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Delegate needs a volume_id")
	}
	if err := subject.ValidateDelegation(req.GetDelegation(), math.MaxInt64); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(req.GetVolumeId()); err != nil {
		return nil, err
	}
	rec, err := f.load(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	if err := f.excludeRaised(req.GetVolumeId(), rec.State()); err != nil {
		return nil, err
	}
	if err := rec.Delegate(req.GetDelegation()); err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.DelegateResponse{}, f.records.store(req.GetVolumeId(), rec)
}

// load returns the record of volume id, for a call that may let somebody else write
// or forget a holder: those whose generation ended, here or at another endpoint of the
// backend, are cut off first. One that cannot be is a holder still. The caller holds
// f.mu.
func (f *VolumeRuntime) load(id string) (*subject.Record, error) {
	rec, err := f.records.load(id)
	if err != nil {
		return nil, err
	}
	for att, auth := range f.authorizations {
		if auth.binding.GetVolumeId() == id && f.generations.cutOff(auth.binding.GetHost().GetGeneration(), att) {
			rec.CutOff(att)
		}
	}
	return rec, nil
}

// ready checks that volume id is there and READY. The caller holds f.mu.
func (f *VolumeRuntime) ready(id string) error {
	v, ok := f.volumes[id]
	if !ok {
		return status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	v.refresh(time.Now())
	if v.state != volumeReady {
		return status.Errorf(codes.FailedPrecondition, "volume %s is %v, not READY", id, v.state)
	}
	return nil
}

func (f *VolumeRuntime) Publish(_ context.Context, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
	return serve(&f.backendFaults, "Publish", req.GetVolumeId(), func() (*volumeruntimev1alpha1.PublishResponse, error) { return f.publish(req) })
}

func (f *VolumeRuntime) publish(req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
	if req.GetAttachmentId() == "" || req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Publish needs an attachment_id and a volume_id")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, err := f.load(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	if _, ok := f.volumes[req.GetVolumeId()]; ok {
		if err := rec.CheckDelegation(req); err != nil {
			return nil, err
		}
	}
	if id := f.Hosts.VolumeRestricted(req.GetVolumeId()); id != "" {
		return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonIntegrityIncident, "integrity incident %s covers volume %s: no new access", id, req.GetVolumeId())
	}
	if _, err := grantMode(req.GetMode()); err != nil {
		return nil, err
	}
	if err := f.ready(req.GetVolumeId()); err != nil {
		return nil, err
	}

	stored, exists := f.publications[req.GetAttachmentId()]
	if exists && stored.req.GetVolumeId() != req.GetVolumeId() {
		return nil, eristatus.Conflict("attachment %s already publishes volume %s", req.GetAttachmentId(), stored.req.GetVolumeId())
	}
	if err := rec.Acquire(req); err != nil {
		return nil, err
	}
	if exists {
		if !sameGrant(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s is already published with different content", req.GetAttachmentId())
		}
		return proto.CloneOf(stored.resp), nil
	}
	if err := f.records.store(req.GetVolumeId(), rec); err != nil {
		return nil, err
	}

	resp := &volumeruntimev1alpha1.PublishResponse{Connection: &corev1alpha1.VolumeConnection{
		Driver: "fake",
		Handle: req.GetVolumeId(),
	}}
	f.publications[req.GetAttachmentId()] = &volumePublication{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

// Unpublish revokes a publication and its credential, and with
// ends_delegation every one of that delegation. A holder that is not fenced is
// released by its host's word only, on a backend that needs it
// (NeedStatements), unless it is a target that never got the right to write.
func (f *VolumeRuntime) Unpublish(_ context.Context, req *volumeruntimev1alpha1.UnpublishRequest) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	return serve(&f.backendFaults, "Unpublish", req.GetVolumeId(), func() (*volumeruntimev1alpha1.UnpublishResponse, error) { return f.unpublish(req) })
}

func (f *VolumeRuntime) unpublish(req *volumeruntimev1alpha1.UnpublishRequest) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	volumeID, delegated := req.GetVolumeId(), req.GetDelegation() != nil || req.GetEndsDelegation() != nil
	if vol, _, ok := f.live(req.GetAttachmentId()); ok && !delegated {
		volumeID = vol
	}
	if _, ok := f.volumes[volumeID]; !ok && delegated {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", volumeID)
	}
	// The release of one attachment relies on the end of its generation only if its host
	// says so (unsure). A clean one needs no block.
	load := f.records.load
	if req.GetEndsDelegation() != nil {
		load = f.load
	}
	rec, err := load(volumeID)
	if err != nil {
		return nil, err
	}
	ended, neverWrote := rec.Ended(req), rec.NeverWrote(req.GetAttachmentId()) && !f.raising[req.GetAttachmentId()]
	// Who may call comes first. Nothing is stored before the host's word.
	gone, err := rec.Release(req)
	if err != nil {
		return nil, err
	}
	if f.wanting[req.GetAttachmentId()] && f.saidGone(req.GetAttachmentId(), req.GetStatements()) {
		delete(f.wanting, req.GetAttachmentId()) // no client is left that an address would have to cut off
	}
	if err := f.excludeFenced(volumeID, gone...); err != nil {
		return nil, err
	}
	if err := f.excludeRaised(volumeID, rec.State()); err != nil {
		return nil, err
	}
	if slices.Contains(gone, req.GetAttachmentId()) && req.GetEndsDelegation() == nil && !ended {
		outcome, over, err := f.letGo(req.GetAttachmentId(), req.GetStatements(), !neverWrote)
		if err != nil && !neverWrote {
			return nil, err
		}
		f.outcomes[req.GetAttachmentId()], f.overs[req.GetAttachmentId()] = outcome, over
		if auth := f.authorizations[req.GetAttachmentId()]; auth != nil {
			rec.Said(req.GetAttachmentId(), auth.binding.GetBindingRevision(), outcome)
		}
	}
	for _, id := range gone {
		if b := f.lift(id, req.GetStatements()); b != nil {
			rec.Said(id, b.holder.BindingRevision, f.outcomes[id])
		}
	}
	if err := f.records.store(volumeID, rec); err != nil {
		return nil, err
	}
	for _, id := range gone {
		f.unpublished[id] = f.unpublished[id] || len(req.GetStatements()) > 0
		if vol, epoch, ok := f.live(id); ok && vol == volumeID {
			delete(f.publications, id)
			delete(f.authorizations, id)
			f.Hosts.Unbind(id)
			f.released[id] = released{subject: vol, epoch: epoch}
		}
	}
	return &volumeruntimev1alpha1.UnpublishResponse{Fenced: req.GetEpoch() <= rec.State().FencedUpTo, Outcome: f.outcomes[req.GetAttachmentId()],
		Excluded: f.overs[req.GetAttachmentId()]}, nil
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
	return serve(&f.backendFaults, "Promote", req.GetVolumeId(), func() (*volumeruntimev1alpha1.PromoteResponse, error) { return f.promote(req) })
}

func (f *VolumeRuntime) promote(req *volumeruntimev1alpha1.PromoteRequest) (*volumeruntimev1alpha1.PromoteResponse, error) {
	if f.generations == nil {
		req = proto.CloneOf(req)
		req.Host = withoutGeneration(req.GetHost())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, err := f.load(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	if _, ok := f.volumes[req.GetVolumeId()]; ok {
		if err := rec.CheckDelegation(req); err != nil {
			return nil, err
		}
	}
	if id := f.Hosts.VolumeRestricted(req.GetVolumeId()); id != "" {
		return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonIntegrityIncident, "integrity incident %s covers volume %s: no promotion", id, req.GetVolumeId())
	}
	volumeID, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if volumeID != req.GetVolumeId() || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is published for volume %s at epoch %d", req.GetAttachmentId(), volumeID, epoch)
	}
	// Its epoch first: a superseded or fenced holder stays that, whatever its
	// binding. The holder in its way last: whoever hears of it ends it.
	perr := rec.Promote(req)
	if perr != nil && eristatus.Reason(perr) != eristatus.ReasonReleaseRequired {
		return nil, perr
	}
	if _, _, live := f.live(req.GetAttachmentId()); live {
		if err := f.promotable(req.GetAttachmentId(), req); err != nil {
			return nil, err
		}
	}
	if perr != nil {
		return nil, perr
	}
	if err := f.excludeFenced(volumeID); err != nil {
		return nil, err
	}
	if f.heldPromotions[req.GetAttachmentId()] || f.heldPromotions[""] {
		f.raising[req.GetAttachmentId()] = true
		f.raise(req.GetAttachmentId())
		return nil, status.Errorf(codes.Unavailable, "the credential of attachment %s may be raised, and the promotion is not finished", req.GetAttachmentId())
	}
	if err := f.records.store(volumeID, rec); err != nil {
		return nil, err
	}
	f.raise(req.GetAttachmentId())
	return &volumeruntimev1alpha1.PromoteResponse{PreviousWriter: rec.PreviousWriter(epoch)}, nil
}

func (f *VolumeRuntime) Fence(_ context.Context, req *volumeruntimev1alpha1.FenceRequest) (*volumeruntimev1alpha1.FenceResponse, error) {
	return serve(&f.backendFaults, "Fence", req.GetVolumeId(), func() (*volumeruntimev1alpha1.FenceResponse, error) { return f.fence(req) })
}

func (f *VolumeRuntime) fence(req *volumeruntimev1alpha1.FenceRequest) (*volumeruntimev1alpha1.FenceResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Fence needs a volume_id")
	}
	if f.generations != nil {
		if err := subject.ValidateLost(req); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.volumes[req.GetVolumeId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.GetVolumeId())
	}
	rec, err := f.records.load(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	fenced, err := rec.Fence(req)
	if err != nil || !fenced {
		return &volumeruntimev1alpha1.FenceResponse{}, err
	}
	if err := f.records.store(req.GetVolumeId(), rec); err != nil {
		return nil, err
	}
	if f.generations == nil {
		f.fenced.record(req.GetVolumeId(), req.GetUpToEpoch(), req.GetHostAddresses())
	}
	covered := func(id string) bool {
		vol, epoch, ok := f.live(id)
		return ok && vol == req.GetVolumeId() && (epoch <= req.GetUpToEpoch() || f.raisedUnder(rec.State(), id))
	}
	missing, ends := "", map[string]bool{}
	for id, auth := range f.authorizations {
		if !covered(id) {
			continue
		}
		delete(f.wanting, id)
		host := auth.binding.GetHost()
		target := rec.State().Holders[id].Mode == subject.MigrationTarget || f.raisedUnder(rec.State(), id)
		couldWrite := !target || f.generations != nil && f.raising[id]
		mayWrite := couldWrite && !f.excluded[id]
		switch {
		case f.generations.isEnded(host.GetGeneration()):
			// excludeFenced blocks it.
		case mayWrite && f.generations != nil && subject.Lost(req, auth.binding.GetCellUid(), host):
			// Nobody writes before the end is in effect, also after a crash.
			f.wanting[id], ends[host.GetGeneration()] = true, true
		case couldWrite && f.generations != nil && subject.Named(req, auth.binding.GetCellUid(), host):
			ends[host.GetGeneration()] = true
		case req.GetHostExclusionRequired() && !f.excludes && mayWrite && !cutOffAt(auth, f.fenced.stand(req.GetVolumeId())):
			f.wanting[id], missing = true, fmt.Sprintf("%s, bound to host %s (generation %q)", id, host.GetName(), host.GetGeneration())
		}
	}
	for _, generation := range slices.Sorted(maps.Keys(ends)) {
		if f.heldExclusions[req.GetVolumeId()] {
			return nil, status.Errorf(codes.Unavailable, "generation %s is not ended yet", generation)
		}
		if err := f.generations.end(generation); err != nil {
			return nil, err
		}
	}
	switch {
	case f.generations == nil && req.GetHostExclusionRequired() && !f.excludes && len(req.GetHostAddresses()) == 0:
		return nil, addressesRequired(req, "no address of the lost host is named")
	case missing != "":
		return nil, addressesRequired(req, "nothing given cuts off the host of attachment "+missing)
	}
	return &volumeruntimev1alpha1.FenceResponse{}, f.excludeFenced(req.GetVolumeId())
}

// raisedUnder reports whether id is a target that a Promote began to give the right to
// write, of the prepared delegation in st, which has ended: the epochs do not say that
// it is over, as it may lie above the watermark.
func (f *VolumeRuntime) raisedUnder(st *subject.SubjectState, id string) bool {
	return f.raising[id] && st != nil && st.Prepared != nil && st.Prepared.Ended && strings.HasPrefix(id, st.Prepared.BaseAttachmentID+".")
}

// raisedBeside refuses that attachment id of a volume in state st gets the right to
// write beside a target that a Promote began to give it, and did not finish with. A
// Promote meets none: the record has one target at a time.
func (f *VolumeRuntime) raisedBeside(st *subject.SubjectState, volumeID, id string) error {
	for _, other := range slices.Sorted(maps.Keys(f.raising)) {
		vol, epoch, ok := f.live(other)
		if other != id && ok && vol == volumeID && !f.excluded[other] && st.Holders[other].Mode == subject.MigrationTarget {
			return eristatus.ReleaseRequired("migration target %s of volume %s at epoch %d may write, and is neither released nor fenced", other, volumeID, epoch)
		}
	}
	return nil
}

// excludeRaised cuts off the targets of raisedUnder.
func (f *VolumeRuntime) excludeRaised(volumeID string, st *subject.SubjectState) error {
	for id := range f.publications {
		if vol, _, _ := f.live(id); vol == volumeID && !f.excluded[id] && f.raisedUnder(st, id) {
			if err := f.excludeOne(volumeID, id); err != nil {
				return err
			}
		}
	}
	return nil
}

// excludeFenced finishes the Fences of a volume whose watermark is on record: of
// the attachments ids, or of all. While one cannot be finished nobody gets
// write access: Unavailable.
func (f *VolumeRuntime) excludeFenced(volumeID string, ids ...string) error {
	st := f.records.state(volumeID)
	for id := range f.publications {
		vol, epoch, _ := f.live(id)
		if vol != volumeID || epoch > st.FencedUpTo || f.excluded[id] || len(ids) > 0 && !slices.Contains(ids, id) {
			continue
		}
		if err := f.excludeOne(volumeID, id); err != nil {
			return err
		}
	}
	return f.excludeRaised(volumeID, &st)
}

// excludeOne cuts off the clients of attachment id, which is over.
func (f *VolumeRuntime) excludeOne(volumeID, id string) error {
	if auth := f.authorizations[id]; auth != nil && f.generations.isEnded(auth.binding.GetHost().GetGeneration()) {
		if err := f.generations.block(auth.binding.GetHost().GetGeneration(), id); err != nil {
			return err
		}
		if b := f.binding(id); f.roots != nil && b != nil {
			f.fencedOn[id] = b
		}
		f.excluded[id] = true
		delete(f.wanting, id)
		return nil
	}
	if f.heldExclusions[volumeID] || f.wanting[id] {
		return status.Errorf(codes.Unavailable, "attachment %s of volume %s is over, but not excluded yet", id, volumeID)
	}
	f.exclude(id)
	f.excluded[id] = true
	return nil
}

// HoldExclusion makes every exclusion of volume id's clients fail until hold is
// false: a Fence then stops after its watermark, as in a crash.
func (f *VolumeRuntime) HoldExclusion(id string, hold bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heldExclusions[id] = hold
}

// HoldPromotion makes every Promote of attachment id, or of all with "", stop, until hold is false,
// after it began to give it the right to write, as in a crash.
func (f *VolumeRuntime) HoldPromotion(id string, hold bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heldPromotions[id] = hold
}

func addressesRequired(req *volumeruntimev1alpha1.FenceRequest, why string) error {
	return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostAddressesRequired,
		"volume %s is fenced up to epoch %d, but a client may still write: %s", req.GetVolumeId(), req.GetUpToEpoch(), why)
}

// cutOffAt reports whether fenced has every address of the host auth is for. A
// host authorized without one is never known to be cut off.
func cutOffAt(auth *hostAuthorization, fenced []string) bool {
	addrs := auth.binding.GetAddresses()
	return len(addrs) > 0 && !slices.ContainsFunc(addrs, func(a string) bool { return !slices.Contains(fenced, a) })
}

// ExcludeWithoutAddresses makes the fake a backend whose Fence needs no address
// to exclude a lost host's clients. By default it answers a Fence that requires
// their exclusion with HOST_ADDRESSES_REQUIRED if it names no address, or not
// those of every host a covered attachment was authorized on. A released
// attachment, one an earlier Fence excluded and a target that was never promoted
// need none.
func (f *VolumeRuntime) ExcludeWithoutAddresses() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.excludes = true
}

// FencedHostAddresses returns, sorted, every host address a Fence of volume
// id carried (FenceRequest host_addresses): the fake records them, as it has
// no clients at addresses to cut off.
func (f *VolumeRuntime) FencedHostAddresses(id string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fenced.of(id)
}

// StandingHostAddresses are those of FencedHostAddresses no Unfence ended.
func (f *VolumeRuntime) StandingHostAddresses(id string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fenced.stand(id)
}

// Unfence ends address fences only: the watermark never lowers.
func (f *VolumeRuntime) Unfence(_ context.Context, req *volumeruntimev1alpha1.UnfenceRequest) (*volumeruntimev1alpha1.UnfenceResponse, error) {
	return serve(&f.backendFaults, "Unfence", req.GetVolumeId(), func() (*volumeruntimev1alpha1.UnfenceResponse, error) { return f.unfence(req) })
}

func (f *VolumeRuntime) unfence(req *volumeruntimev1alpha1.UnfenceRequest) (*volumeruntimev1alpha1.UnfenceResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Unfence needs a volume_id")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.volumes[req.GetVolumeId()]; !ok && req.GetDelegation() != nil {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.GetVolumeId())
	}
	rec, err := f.records.load(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	above, err := rec.Unfence(req)
	if err != nil {
		return nil, err
	}
	f.fenced.unfence(req.GetVolumeId(), above)
	return &volumeruntimev1alpha1.UnfenceResponse{}, nil
}

// Restart models a new process on the same storage: what a backend stores
// survives it (volumes, publications, bindings, and the epochs and delegation
// of each volume); the hosts it was asked about, and answers DropAnswers was to
// lose, do not. It is safe while the fake serves.
func (f *VolumeRuntime) Restart() {
	f.Identity.Restart()
	f.Hosts.restart()
	f.forgetDrops()
}

// Delegation returns the last delegation of volume id, active or ended, nil if
// it never had one.
func (f *VolumeRuntime) Delegation(id string) *subject.DelegationState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.records.state(id).Delegation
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
	st := f.records.state(vol)
	return ok && epoch > st.FencedUpTo && epoch >= st.Active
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
func (f *VolumeRuntime) FailFence(id string, err error) { f.FailCall("Fence", id, err) }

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

// AssessHosts reports the provider's readiness per host (Hosts), and keeps the
// hosts apart per cell_uid.
func (f *VolumeRuntime) AssessHosts(_ context.Context, req *volumeruntimev1alpha1.AssessHostsRequest) (*volumeruntimev1alpha1.AssessHostsResponse, error) {
	hosts := f.Hosts.assessFor(req.GetCellUid(), req.GetHosts())
	f.generations.assess(hosts)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fenced.shown {
		f.fenced.cutOff(req.GetHosts(), hosts)
	}
	return &volumeruntimev1alpha1.AssessHostsResponse{Hosts: hosts}, nil
}

// ShowAddressFences makes AssessHosts report a host not Ready
// (OutstandingHostFence) while an address fence cuts one of its addresses off,
// as a real backend does. By default the fake leaves that to SetReady: core
// ends no address fence of a volume, so a host once fenced would stay out.
func (f *VolumeRuntime) ShowAddressFences() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fenced.shown = true
}

// Unpublished reports whether attachment id was unpublished.
func (f *VolumeRuntime) Unpublished(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.unpublished[id]
	return ok
}

// Stated reports whether an Unpublish of attachment id carried a statement.
func (f *VolumeRuntime) Stated(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.unpublished[id]
}
