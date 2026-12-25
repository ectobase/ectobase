// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"crypto/rand"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/eri/subject"
)

// VolumePlugin is a fake VolumePlugin on one host. Its subject is the volume_id
// and its holders are attachment ids. It stages every volume as a block
// device.
//
// It keeps a Stage that HoldCall holds, over a Restart and a Reboot too.
type VolumePlugin struct {
	volumepluginv1alpha1.UnimplementedVolumePluginServer
	Identity
	holds

	// Authority, when set, enforces host scope on Stage and Promote
	// (core.HostIncarnation); unset, any host is accepted.
	Authority HostAuthority
	// CheckCredential, when set, is what the backend answers Stage's
	// credential with (VolumeRuntime.CheckCredential); unset, any is
	// accepted.
	CheckCredential func(attachmentID string, credential []byte) error
	// Signer, when set, signs the statement every Unstage answers; unset, the
	// plugin is one of a backend that needs none (VolumeRuntime.NeedStatements).
	Signer *statement.Signer
	// Backend, when set, sees the plugin's clients: a VolumeRuntime.
	Backend ClientBackend

	mu sync.Mutex
	// boot is the host's boot id, another one after Reboot. What follows is of this
	// boot, but for what the tests set.
	boot string
	// letGo is what the plugin records of each attachment it was asked to let go of.
	letGo map[string]*lettingGo
	// writeCache, inUse, failFlush and unanswered are the attachments
	// SetWriteCache, SetInUse, FailFlush and SetUnanswered name.
	writeCache, inUse, failFlush, unanswered map[string]bool

	// disks are of NewLocalEphemeralPlugin; nil without.
	disks *localDisks

	tracker  *subject.Tracker
	staged   map[string]*volumeStage
	released map[string]released
	// lost: see LoseRecords.
	lost bool
}

type volumeStage struct {
	req  *volumepluginv1alpha1.StageRequest
	resp *volumepluginv1alpha1.StageResponse
	// client is the backend's name for the mapping's client.
	client string
	// writable: a guest may have written to it. A target that was never
	// promoted and a read-only disk have nothing to lose.
	writable bool
	// flushFailed: a flush failed while the backend still served the client.
	flushFailed bool
}

// ClientBackend is what a VolumePlugin needs of the backend its clients
// connect to.
type ClientBackend interface {
	Connect(attachmentID, client string, credential []byte) error
	Disconnect(client string)
	// Excluded reports whether the backend has cut client off for good.
	Excluded(client string) bool
}

// lettingGo is the plugin's record of how an attachment ended here.
type lettingGo struct {
	// clients are those the attachment ever had on this host.
	clients []string
	// unsure: writes the guest was told are done may be missing. It stays.
	unsure bool
	// unsettled: a request of the device was never answered. It stays.
	unsettled bool
	// generation is the one it was staged under. flushFailed and cutOff say why it
	// is unsure.
	generation          string
	flushFailed, cutOff bool
}

// NewVolumePlugin returns an empty fake VolumePlugin. Its host's boot is this
// machine's, as a computelet without another id takes it, until SetBoot.
func NewVolumePlugin() *VolumePlugin {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		boot = []byte(rand.Text())
	}
	return &VolumePlugin{
		tracker:  subject.NewTracker(subject.NodeTier),
		staged:   map[string]*volumeStage{},
		released: map[string]released{},

		boot:       strings.TrimSpace(string(boot)),
		letGo:      map[string]*lettingGo{},
		writeCache: map[string]bool{},
		inUse:      map[string]bool{},
		failFlush:  map[string]bool{},
		unanswered: map[string]bool{},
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
	f.await("Stage", req.GetAttachmentId())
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

	if f.lost {
		return nil, errNoRecords
	}
	if host := req.GetHost(); !subject.OfBoot(host.GetGeneration(), f.boot) {
		return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonStaleHostIncarnation, "generation %q of host %s is not of its present boot %s", host.GetGeneration(), host.GetName(), f.boot)
	}
	stored, exists := f.staged[req.GetAttachmentId()]
	if exists && stored.req.GetVolumeId() != req.GetVolumeId() {
		return nil, eristatus.Conflict("attachment %s already stages volume %s", req.GetAttachmentId(), stored.req.GetVolumeId())
	}
	if !exists {
		// First: a refusal for want of room leaves nothing behind.
		if err := f.disks.fits(req.GetAttachmentId()); err != nil {
			return nil, err
		}
	}
	if err := f.tracker.Acquire(req.GetVolumeId(), req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists {
		if !sameGrant(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s is already staged with different content", req.GetAttachmentId())
		}
		stored.writable = stored.writable || mode == subject.Active && !req.GetReadOnly()
		return proto.CloneOf(stored.resp), nil
	}

	client := "client-" + rand.Text()
	if f.Backend != nil {
		if err := f.Backend.Connect(req.GetAttachmentId(), client, req.GetConnection().GetCredential()); err != nil {
			return nil, err
		}
	}
	resp := &volumepluginv1alpha1.StageResponse{
		Device:    &corev1alpha1.VolumeDevice{Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: f.disks.device(req.GetAttachmentId())}},
		Decrypted: req.GetEncryption() != nil,
	}
	f.staged[req.GetAttachmentId()] = &volumeStage{req: proto.CloneOf(req), resp: resp, client: client, writable: mode == subject.Active && !req.GetReadOnly()}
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
	if f.lost {
		return nil, errNoRecords
	}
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
	if s := f.staged[req.GetAttachmentId()]; s != nil {
		s.writable = !s.req.GetReadOnly()
	}
	return &volumepluginv1alpha1.PromoteResponse{}, nil
}

// Unstage lets go of an attachment for good, and says with Signer how it ended.
// It is Unavailable while a guest uses the device, while a request of it is not
// answered, and while a disk without a write cache cannot be flushed: the last
// two only until the backend has cut the client off.
func (f *VolumePlugin) Unstage(_ context.Context, req *volumepluginv1alpha1.UnstageRequest) (*volumepluginv1alpha1.UnstageResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost {
		return nil, errNoRecords
	}
	id, volumeID := req.GetAttachmentId(), req.GetVolumeId()
	if f.inUse[id] {
		return nil, status.Errorf(codes.Unavailable, "a guest uses attachment %s", id)
	}
	stage := f.staged[id]
	if stage != nil {
		volumeID = stage.req.GetVolumeId()
	}
	// From here on it is never staged again, whatever becomes of the flush.
	if volumeID != "" {
		f.tracker.Tombstone(volumeID, id)
	}
	if stage != nil {
		excluded := f.Backend != nil && f.Backend.Excluded(stage.client)
		stage.flushFailed = stage.flushFailed || stage.writable && !excluded && f.failFlush[id]
		failed := stage.writable && (f.failFlush[id] || excluded)
		if !excluded && (f.unanswered[id] || failed && !f.writeCache[id]) {
			return nil, status.Errorf(codes.Unavailable, "attachment %s is not flushed; its device stays", id)
		}
		f.letGoOf(id, stage, failed, stage.writable && f.unanswered[id])
		f.letGo[id].cutOff = f.letGo[id].cutOff || excluded
		f.released[id] = released{subject: volumeID, epoch: stage.req.GetEpoch()}
	}
	if f.Signer == nil || req.GetHost() == nil || req.GetBindingRevision() == 0 {
		return &volumepluginv1alpha1.UnstageResponse{}, nil
	}
	st := &corev1alpha1.ReleaseStatement{VolumeId: volumeID, AttachmentId: id, Epoch: req.GetEpoch(), BindingRevision: req.GetBindingRevision(),
		Host: req.GetHost(), BootId: f.boot, Outcome: corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED, Settled: true}
	switch rec := f.letGo[id]; {
	case rec != nil:
		st.Clients, st.Settled, st.Outcome = rec.clients, !rec.unsettled, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
		if rec.unsure {
			st.Outcome = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
			// A flush that failed before the cut leaves no reason.
			if rec.cutOff && !rec.flushFailed {
				st.UnsureReason = corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
			}
		}
		if rec.generation != "" {
			// What it was staged under, whatever the caller says.
			st.Host = proto.CloneOf(st.GetHost())
			st.Host.Generation = rec.generation
		}
	case !subject.OfBoot(req.GetHost().GetGeneration(), f.boot):
		// Of that boot the plugin knows nothing, so it calls nothing clean.
		st.Outcome, st.Settled = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE, false
		st.UnsureReason = corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER
	}
	signed, err := f.Signer.Sign(st)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "signing the release statement of attachment %s: %v", id, err)
	}
	return &volumepluginv1alpha1.UnstageResponse{Statement: signed}, nil
}

// letGoOf ends attachment id's stage here and records how.
func (f *VolumePlugin) letGoOf(id string, stage *volumeStage, unsure, unsettled bool) {
	delete(f.staged, id)
	f.disks.remove(id)
	rec := f.letGo[id]
	if rec == nil {
		rec = &lettingGo{}
		f.letGo[id] = rec
	}
	rec.clients = append(rec.clients, stage.client)
	rec.unsure, rec.unsettled = rec.unsure || unsure, rec.unsettled || unsettled
	rec.generation, rec.flushFailed = stage.req.GetHost().GetGeneration(), rec.flushFailed || stage.flushFailed
	if f.Backend != nil {
		f.Backend.Disconnect(stage.client)
	}
}

// Reboot is a reboot of the host: every device is gone without a flush, and the
// plugin begins with empty records, also if it had lost them.
func (f *VolumePlugin) Reboot() { f.SetBoot(rand.Text()) }

// SetBoot is Reboot into the boot with this id.
func (f *VolumePlugin) SetBoot(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, stage := range f.staged {
		if f.Backend != nil {
			f.Backend.Disconnect(stage.client)
		}
	}
	f.boot, f.tracker = id, subject.NewTracker(subject.NodeTier)
	clear(f.staged)
	f.disks.removeAll()
	clear(f.released)
	clear(f.letGo)
	clear(f.inUse)
	f.lost = false
	f.SetUnready(false)
	f.Restart()
}

// Boot returns the id of the host's present boot.
func (f *VolumePlugin) Boot() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boot
}

// LoseRecords restarts the plugin without its records, or with them again, in the
// same boot of the host. Without them it is not ready, and serves nothing.
func (f *VolumePlugin) LoseRecords(lost bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lost = lost
	f.SetUnready(lost)
	f.Restart()
}

// SetInUse says whether a guest uses attachment id's device.
func (f *VolumePlugin) SetInUse(id string, inUse bool) { f.set(f.inUse, id, inUse) }

// SetWriteCache says whether attachment id's disk has a volatile write cache:
// then one failed flush loses writes for good.
func (f *VolumePlugin) SetWriteCache(id string, cache bool) { f.set(f.writeCache, id, cache) }

// FailFlush makes every flush of attachment id fail, or work again.
func (f *VolumePlugin) FailFlush(id string, fail bool) { f.set(f.failFlush, id, fail) }

// SetUnanswered says whether the backend leaves a request of attachment id's
// device without an answer.
func (f *VolumePlugin) SetUnanswered(id string, hangs bool) { f.set(f.unanswered, id, hangs) }

func (f *VolumePlugin) set(of map[string]bool, id string, v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	of[id] = v
}

// Client returns the backend's name for the client of attachment id's device,
// "" if it is not staged.
func (f *VolumePlugin) Client(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.staged[id]; s != nil {
		return s.client
	}
	return ""
}

// AttachmentIDs returns the ids of the attachments the fake stages, sorted,
// so tests can check what a host still has staged.
func (f *VolumePlugin) AttachmentIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.staged))
}
