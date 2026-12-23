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

	"github.com/ectobase/ectobase/eri/capability"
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

	// Hosts is the provider's host-scoped state: its bindings, its
	// readiness per host, its incidents and its declaration. AssessHosts
	// reports from it, and a NetworkPlugin may take it as its Authority.
	Hosts *Bindings

	mu        sync.Mutex
	tracker   *subject.Tracker
	commits   map[string]*networkruntimev1alpha1.CommitRequest
	released  map[string]released
	preferred map[string]string
	// fenced are the host addresses of every Fence, by subject.
	fenced fencedAddresses
	// missed are the reasons MissHost recorded, by subject.
	missed map[string]string
}

// Route is where the fabric sends a subject's traffic: the preferred
// attachment and the binding it was committed with, as a string.
type Route struct {
	AttachmentID, Binding string
}

// NewNetworkRuntime returns an empty fake NetworkRuntime.
func NewNetworkRuntime() *NetworkRuntime {
	return &NetworkRuntime{
		Hosts:     NewBindings(),
		tracker:   subject.NewTracker(subject.BackendTier),
		commits:   map[string]*networkruntimev1alpha1.CommitRequest{},
		released:  map[string]released{},
		preferred: map[string]string{},
		missed:    map[string]string{},
		Identity: Identity{
			Provider: provider,
			Services: []string{networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName},
			// It records the addresses it is given (FencedHostAddresses). A
			// test of a provider without address fencing removes it.
			Capabilities: map[string]string{capability.AddressFencing: "true"},
		},
	}
}

// Register installs the fake and its Identity on s.
func (f *NetworkRuntime) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	networkruntimev1alpha1.RegisterNetworkRuntimeServer(s, f)
}

// Preferred returns the route the fabric prefers for subj, and false if
// there is none.
func (f *NetworkRuntime) Preferred(subj *corev1alpha1.NetworkSubject) (Route, bool) {
	key, err := networkSubject(subj)
	if err != nil {
		return Route{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.commits[f.preferred[key]]
	if !ok {
		return Route{}, false
	}
	return Route{AttachmentID: c.GetAttachmentId(), Binding: string(c.GetBinding())}, true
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
		// The fake keeps the binding it committed.
		if !sameGrant(stored, req) {
			return nil, eristatus.Conflict("attachment %s is already committed with a different binding or context", req.GetAttachmentId())
		}
		return &networkruntimev1alpha1.CommitResponse{}, nil
	}

	f.commits[req.GetAttachmentId()] = proto.CloneOf(req)
	if mode == subject.Active {
		f.preferred[subj] = req.GetAttachmentId()
	}
	return &networkruntimev1alpha1.CommitResponse{}, nil
}

// live returns the subject key and epoch attachment id is committed at.
func (f *NetworkRuntime) live(id string) (string, int64, bool) {
	c, ok := f.commits[id]
	if !ok {
		return "", 0, false
	}
	subj, _ := networkSubject(c.GetSubject())
	return subj, c.GetEpoch(), true
}

// Withdraw withdraws an attachment. Like every cleanup verb it never fails.
func (f *NetworkRuntime) Withdraw(_ context.Context, req *networkruntimev1alpha1.WithdrawRequest) (*networkruntimev1alpha1.WithdrawResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	subj, err := networkSubject(req.GetSubject())
	if s, epoch, ok := f.live(req.GetAttachmentId()); ok {
		subj, err = s, nil
		delete(f.commits, req.GetAttachmentId())
		f.released[req.GetAttachmentId()] = released{subject: s, epoch: epoch}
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
	want, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	subj, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if subj != want || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is committed for subject %s at epoch %d", req.GetAttachmentId(), subj, epoch)
	}
	if err := f.tracker.Promote(subj, epoch); err != nil {
		return nil, err
	}
	if _, ok := f.commits[req.GetAttachmentId()]; ok {
		f.preferred[subj] = req.GetAttachmentId()
	}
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
	f.fenced.record(subj, req.GetHostAddresses())
	resp := &networkruntimev1alpha1.FenceResponse{}
	if len(req.GetHostAddresses()) > 0 {
		resp.HostNotCutOff = f.missed[subj]
	}
	return resp, nil
}

// MissHost makes every Fence of subj that carries host addresses answer that
// they did not cut its host off, for reason (FenceResponse host_not_cut_off),
// as a backend does that knows the host at another address; it fences subj
// all the same. An empty reason lets the addresses cut it off again.
func (f *NetworkRuntime) MissHost(subj *corev1alpha1.NetworkSubject, reason string) error {
	key, err := networkSubject(subj)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.missed[key] = reason
	return nil
}

// FencedHostAddresses returns, sorted, every host address a Fence of subj
// carried (FenceRequest host_addresses): the fake records them, as it has no
// clients at addresses to cut off.
func (f *NetworkRuntime) FencedHostAddresses(subj *corev1alpha1.NetworkSubject) []string {
	key, err := networkSubject(subj)
	if err != nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fenced.of(key)
}

// Unfence changes nothing: the watermark never lowers, and the fake cuts off
// no addresses.
func (f *NetworkRuntime) Unfence(_ context.Context, req *networkruntimev1alpha1.UnfenceRequest) (*networkruntimev1alpha1.UnfenceResponse, error) {
	if _, err := networkSubject(req.GetSubject()); err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.UnfenceResponse{}, nil
}

// AssessHosts reports the provider's readiness per host (Hosts).
func (f *NetworkRuntime) AssessHosts(_ context.Context, req *networkruntimev1alpha1.AssessHostsRequest) (*networkruntimev1alpha1.AssessHostsResponse, error) {
	return &networkruntimev1alpha1.AssessHostsResponse{Hosts: f.Hosts.Assess(req.GetHosts())}, nil
}
