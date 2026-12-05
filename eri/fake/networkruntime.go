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
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// NetworkRuntime is a fake NetworkRuntime. Its subject is machine_id/interface
// and its holders are attachment ids. It records, per subject, which
// attachment the fabric prefers: the active holder, never a migration target.
type NetworkRuntime struct {
	networkruntimev1alpha1.UnimplementedNetworkRuntimeServer
	Identity

	mu        sync.Mutex
	tracker   *subject.Tracker
	commits   map[string]*networkruntimev1alpha1.CommitRequest
	preferred map[string]string
}

// NewNetworkRuntime returns an empty fake NetworkRuntime.
func NewNetworkRuntime() *NetworkRuntime {
	return &NetworkRuntime{tracker: subject.NewTracker(subject.BackendTier), Identity: Identity{
		Provider: provider,
		Services: []string{networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName},
	}}
}

// Register installs the fake and its Identity on s.
func (f *NetworkRuntime) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	networkruntimev1alpha1.RegisterNetworkRuntimeServer(s, f)
}

// Preferred returns the attachment the fabric prefers for subj, or "" if none.
func (f *NetworkRuntime) Preferred(subj *corev1alpha1.NetworkSubject) string {
	key, err := networkSubject(subj)
	if err != nil {
		return ""
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.preferred[key]
}

func (f *NetworkRuntime) prefer(subj, id string) {
	if f.preferred == nil {
		f.preferred = map[string]string{}
	}
	f.preferred[subj] = id
}

func (f *NetworkRuntime) Commit(_ context.Context, req *networkruntimev1alpha1.CommitRequest) (*networkruntimev1alpha1.CommitResponse, error) {
	if req.GetAttachmentId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Commit needs an attachment_id")
	}
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	stored, exists := f.commits[req.GetAttachmentId()]
	if exists && !proto.Equal(stored.GetSubject(), req.GetSubject()) {
		return nil, eristatus.Conflict("attachment %s is already committed for another subject", req.GetAttachmentId())
	}
	if err := f.tracker.Acquire(subj, req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists {
		if !proto.Equal(stored, req) {
			return nil, eristatus.Conflict("attachment %s is already committed with different content", req.GetAttachmentId())
		}
		return &networkruntimev1alpha1.CommitResponse{}, nil
	}

	if f.commits == nil {
		f.commits = map[string]*networkruntimev1alpha1.CommitRequest{}
	}
	f.commits[req.GetAttachmentId()] = proto.CloneOf(req)
	if mode == subject.Active {
		f.prefer(subj, req.GetAttachmentId())
	}
	return &networkruntimev1alpha1.CommitResponse{}, nil
}

func (f *NetworkRuntime) Withdraw(_ context.Context, req *networkruntimev1alpha1.WithdrawRequest) (*networkruntimev1alpha1.WithdrawResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	subj, err := networkSubject(req.GetSubject())
	if c, ok := f.commits[req.GetAttachmentId()]; ok {
		subj, err = networkSubject(c.GetSubject())
		delete(f.commits, req.GetAttachmentId())
	}
	if err == nil {
		f.tracker.Release(subj, req.GetAttachmentId())
		if f.preferred[subj] == req.GetAttachmentId() {
			delete(f.preferred, subj)
		}
	}
	return &networkruntimev1alpha1.WithdrawResponse{}, nil
}

func (f *NetworkRuntime) Promote(_ context.Context, req *networkruntimev1alpha1.PromoteRequest) (*networkruntimev1alpha1.PromoteResponse, error) {
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.commits[req.GetAttachmentId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "attachment %s not found", req.GetAttachmentId())
	}
	if !proto.Equal(c.GetSubject(), req.GetSubject()) || c.GetEpoch() != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is committed for another subject or epoch", req.GetAttachmentId())
	}
	if err := f.tracker.Promote(subj, req.GetEpoch()); err != nil {
		return nil, err
	}
	f.prefer(subj, req.GetAttachmentId())
	return &networkruntimev1alpha1.PromoteResponse{}, nil
}

func (f *NetworkRuntime) Fence(_ context.Context, req *networkruntimev1alpha1.FenceRequest) (*networkruntimev1alpha1.FenceResponse, error) {
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.tracker.Fence(subj, req.GetUpToEpoch()); err != nil {
		return nil, err
	}
	if c, ok := f.commits[f.preferred[subj]]; ok && c.GetEpoch() <= req.GetUpToEpoch() {
		delete(f.preferred, subj)
	}
	return &networkruntimev1alpha1.FenceResponse{}, nil
}

func (f *NetworkRuntime) Unfence(_ context.Context, req *networkruntimev1alpha1.UnfenceRequest) (*networkruntimev1alpha1.UnfenceResponse, error) {
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.tracker.Unfence(subj)
	return &networkruntimev1alpha1.UnfenceResponse{}, nil
}
