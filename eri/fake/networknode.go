// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networknodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networknode/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// NetworkNode is a fake NetworkNode. Its subject is machine_id/interface and
// its holders are attachment ids. It always plumbs a tap device.
type NetworkNode struct {
	networknodev1alpha1.UnimplementedNetworkNodeServer
	Identity

	mu          sync.Mutex
	tracker     *subject.Tracker
	attachments map[string]*networkAttachment
}

type networkAttachment struct {
	req  *networknodev1alpha1.AttachRequest
	resp *networknodev1alpha1.AttachResponse
}

// NewNetworkNode returns an empty fake NetworkNode.
func NewNetworkNode() *NetworkNode {
	return &NetworkNode{tracker: subject.NewTracker(subject.NodeTier), Identity: Identity{
		Provider: provider,
		Services: []string{networknodev1alpha1.NetworkNode_ServiceDesc.ServiceName},
	}}
}

// Register installs the fake and its Identity on s.
func (f *NetworkNode) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	networknodev1alpha1.RegisterNetworkNodeServer(s, f)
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

func (f *NetworkNode) Attach(_ context.Context, req *networknodev1alpha1.AttachRequest) (*networknodev1alpha1.AttachResponse, error) {
	if req.GetAttachmentId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Attach needs an attachment_id")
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
		return nil, status.Errorf(codes.FailedPrecondition, "the fake only plumbs tap devices; accepted kinds are %v", req.GetAcceptedDeviceKinds())
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	stored, exists := f.attachments[req.GetAttachmentId()]
	if exists && !proto.Equal(stored.req.GetSubject(), req.GetSubject()) {
		return nil, eristatus.Conflict("attachment %s already exists for another subject", req.GetAttachmentId())
	}
	if err := f.tracker.Acquire(subj, req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists {
		if !proto.Equal(stored.req, req) {
			return nil, eristatus.Conflict("attachment %s already exists with different content", req.GetAttachmentId())
		}
		return proto.CloneOf(stored.resp), nil
	}

	name := req.GetAttachmentId()
	if len(name) > 8 {
		name = name[:8]
	}
	mac := req.GetMac()
	if mac == "" {
		mac = fakeMAC(req.GetAttachmentId())
	}
	resp := &networknodev1alpha1.AttachResponse{
		Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap-" + name}}},
		Mac:    mac,
		Mtu:    1500,
	}
	if f.attachments == nil {
		f.attachments = map[string]*networkAttachment{}
	}
	f.attachments[req.GetAttachmentId()] = &networkAttachment{req: proto.CloneOf(req), resp: resp}
	return proto.CloneOf(resp), nil
}

func (f *NetworkNode) Promote(_ context.Context, req *networknodev1alpha1.PromoteRequest) (*networknodev1alpha1.PromoteResponse, error) {
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.attachments[req.GetAttachmentId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "attachment %s not found", req.GetAttachmentId())
	}
	if !proto.Equal(a.req.GetSubject(), req.GetSubject()) || a.req.GetEpoch() != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is held for another subject or epoch", req.GetAttachmentId())
	}
	if err := f.tracker.Promote(subj, req.GetEpoch()); err != nil {
		return nil, err
	}
	return &networknodev1alpha1.PromoteResponse{}, nil
}

func (f *NetworkNode) Detach(_ context.Context, req *networknodev1alpha1.DetachRequest) (*networknodev1alpha1.DetachResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a, ok := f.attachments[req.GetAttachmentId()]; ok {
		subj, _ := networkSubject(a.req.GetSubject())
		f.tracker.Release(subj, req.GetAttachmentId())
		delete(f.attachments, req.GetAttachmentId())
	} else if subj, err := networkSubject(req.GetSubject()); err == nil {
		f.tracker.Release(subj, req.GetAttachmentId())
	}
	return &networknodev1alpha1.DetachResponse{}, nil
}
