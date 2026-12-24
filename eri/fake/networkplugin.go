// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// NetworkPlugin is a fake NetworkPlugin. Its subject is machine_id/interface and
// its holders are attachment ids. It always plumbs a tap device. It keeps an
// Attach that HoldCall holds, over a Reboot too.
type NetworkPlugin struct {
	networkpluginv1alpha1.UnimplementedNetworkPluginServer
	Identity
	holds

	// Node names the fake's host in the bindings it answers (see Binding).
	// NewNetworkPlugin gives each fake its own, fake-node-<n>; set it before
	// the fake serves to choose another.
	Node string

	// Bare makes every Attach answer a device only: no mac, no mtu and an
	// empty binding, as a provider whose backend needs nothing of the host
	// does. Set it before the fake serves.
	Bare bool

	// Authority, when set, enforces host scope on Attach and Promote
	// (core.HostIncarnation); unset, any host is accepted.
	Authority HostAuthority
	// IssueIdentity, when set, is a network that gives each host generation an
	// identity of its own (Generations.Identity). Attach puts it in the binding.
	IssueIdentity func(generation string) (string, error)

	mu sync.Mutex
	// boot is the host's boot, another one after Reboot, and boots the host
	// generations it attached under, each with its boot.
	boot        string
	boots       hostBoots
	tracker     *subject.Tracker
	attachments map[string]*networkAttachment
	released    map[string]released
	// lost: see LoseRecords.
	lost bool
}

type networkAttachment struct {
	req  *networkpluginv1alpha1.AttachRequest
	resp *networkpluginv1alpha1.AttachResponse
}

// nodeSeq numbers the fake NetworkPlugins, so each has a node of its own.
var nodeSeq atomic.Int64

// NewNetworkPlugin returns an empty fake NetworkPlugin, with a node of its own.
func NewNetworkPlugin() *NetworkPlugin {
	return &NetworkPlugin{
		Node:        fmt.Sprintf("fake-node-%d", nodeSeq.Add(1)),
		tracker:     subject.NewTracker(subject.NodeTier),
		attachments: map[string]*networkAttachment{},
		released:    map[string]released{},
		boot:        rand.Text(),
		boots:       hostBoots{},
		Identity: Identity{
			Provider: provider,
			Services: []string{networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName},
			// A detached attachment id is never attached again (the tracker).
			Capabilities: map[string]string{"eri.ectobase.dev/device-kinds": corev1alpha1.DeviceKind_DEVICE_KIND_TAP.String(), "eri.ectobase.dev/safe-retry": "Attach"},
		},
	}
}

// Register installs the fake and its Identity on s.
func (f *NetworkPlugin) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	networkpluginv1alpha1.RegisterNetworkPluginServer(s, f)
}

// networkSubject is the tracker key of a NetworkSubject.
func networkSubject(s *corev1alpha1.NetworkSubject) (string, error) {
	if s.GetMachineId() == "" || s.GetInterface() == "" {
		return "", status.Error(codes.InvalidArgument, "subject needs a machine_id and an interface")
	}
	return s.GetMachineId() + "/" + s.GetInterface(), nil
}

// fakeMAC derives a locally administered unicast MAC from id.
func fakeMAC(id string) string {
	h := sha256.Sum256([]byte(id))
	return fmt.Sprintf("02:%02x:%02x:%02x:%02x:%02x", h[0], h[1], h[2], h[3], h[4])
}

func (f *NetworkPlugin) Attach(ctx context.Context, req *networkpluginv1alpha1.AttachRequest) (*networkpluginv1alpha1.AttachResponse, error) {
	if req.GetAttachmentId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Attach needs an attachment_id")
	}
	f.await("Attach", req.GetAttachmentId())
	f.mu.Lock()
	err := f.boots.admit(req.GetHost(), f.boot)
	if f.lost {
		err = errNoRecords
	}
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if f.Authority != nil {
		if err := f.Authority.AuthorizeHost(ctx, req.GetAttachmentId(), "", req.GetHost()); err != nil {
			return nil, err
		}
	}
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	if !slices.Contains(req.GetAcceptedDeviceKinds(), corev1alpha1.DeviceKind_DEVICE_KIND_TAP) {
		return nil, eristatus.Unsupported("the fake only plumbs tap devices; accepted kinds are %v", req.GetAcceptedDeviceKinds())
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	if err := f.boots.note(req.GetHost(), f.boot); err != nil {
		return nil, err
	}
	binding := f.Binding(req.GetAttachmentId())
	if f.IssueIdentity != nil {
		identity, err := f.IssueIdentity(req.GetHost().GetGeneration())
		if err != nil {
			return nil, err
		}
		binding = append(binding, "@"+identity...)
	}
	stored, exists := f.attachments[req.GetAttachmentId()]
	if exists && !proto.Equal(stored.req.GetSubject(), req.GetSubject()) {
		return nil, eristatus.Conflict("attachment %s already exists for another subject", req.GetAttachmentId())
	}
	if err := f.tracker.Acquire(subj, req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists {
		if !sameGrant(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s already exists with different content", req.GetAttachmentId())
		}
		return proto.CloneOf(stored.resp), nil
	}

	name := req.GetAttachmentId()
	if len(name) > 8 {
		name = name[:8]
	}
	resp := &networkpluginv1alpha1.AttachResponse{
		Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap-" + name}}},
	}
	if !f.Bare {
		resp.Mac, resp.Mtu, resp.Binding = fakeMAC(req.GetAttachmentId()), 1500, binding
	}
	f.attachments[req.GetAttachmentId()] = &networkAttachment{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

// live returns the subject key and epoch attachment id holds.
func (f *NetworkPlugin) live(id string) (string, int64, bool) {
	a, ok := f.attachments[id]
	if !ok {
		return "", 0, false
	}
	subj, _ := networkSubject(a.req.GetSubject())
	return subj, a.req.GetEpoch(), true
}

func (f *NetworkPlugin) Promote(ctx context.Context, req *networkpluginv1alpha1.PromoteRequest) (*networkpluginv1alpha1.PromoteResponse, error) {
	if f.Authority != nil {
		if err := f.Authority.AuthorizeHost(ctx, req.GetAttachmentId(), "", req.GetHost()); err != nil {
			return nil, err
		}
	}
	want, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost {
		return nil, errNoRecords
	}
	subj, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if subj != want || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is held for subject %s at epoch %d", req.GetAttachmentId(), subj, epoch)
	}
	if err := f.tracker.Promote(subj, epoch); err != nil {
		return nil, err
	}
	return &networkpluginv1alpha1.PromoteResponse{}, nil
}

// Detach removes an attachment. Like every cleanup verb it never fails, but without
// the fake's records (LoseRecords).
func (f *NetworkPlugin) Detach(_ context.Context, req *networkpluginv1alpha1.DetachRequest) (*networkpluginv1alpha1.DetachResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost {
		return nil, errNoRecords
	}
	if subj, epoch, ok := f.live(req.GetAttachmentId()); ok {
		f.tracker.Release(subj, req.GetAttachmentId())
		delete(f.attachments, req.GetAttachmentId())
		f.released[req.GetAttachmentId()] = released{subject: subj, epoch: epoch}
	} else if subj, err := networkSubject(req.GetSubject()); err == nil {
		f.tracker.Tombstone(subj, req.GetAttachmentId())
	}
	return &networkpluginv1alpha1.DetachResponse{}, nil
}

// Reboot is a reboot of the host: every device is gone, and the plugin still
// knows which attachments were detached, unless it lost its records: then it begins
// empty ones.
func (f *NetworkPlugin) Reboot() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.boot = rand.Text()
	clear(f.attachments)
	if f.lost {
		f.lost, f.released, f.tracker = false, map[string]released{}, subject.NewTracker(subject.NodeTier)
		f.SetUnready(false)
	}
	f.Restart()
}

// LoseRecords restarts the plugin without its records, or with them again: without
// them it is not ready, and serves nothing.
func (f *NetworkPlugin) LoseRecords(lost bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lost = lost
	f.SetUnready(lost)
	f.Restart()
}

// AttachmentIDs returns the ids of the attachments the fake holds, sorted.
// Tests use it to check that a host ends empty.
func (f *NetworkPlugin) AttachmentIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.attachments))
}

// Binding is the binding Attach answers for the attachment id: bytes of its
// own per host and attachment, and no valid UTF-8, so that whoever takes
// them for text shows.
func (f *NetworkPlugin) Binding(id string) []byte {
	return append([]byte{0xff, 0x00}, f.Node+"/"+id...)
}

// Rebind makes the fake answer binding for the attachment id from now on,
// as a host whose plumbing changed under a live attachment would. The
// contract forbids it (AttachResponse.binding): core's computelet answers
// it by asking central to recover the Machine. It reports whether the fake
// holds the attachment.
func (f *NetworkPlugin) Rebind(id string, binding []byte) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.attachments[id]
	if ok {
		a.resp.Binding = slices.Clone(binding)
	}
	return ok
}
