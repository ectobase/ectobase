// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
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
// Every verb takes the faults of a backend: HoldCall, FailCall and DropAnswers.
//
// It takes delegations (core.Delegation), from its durable records, which
// Restart keeps. Without the delegation capability (SetCapability with an
// empty value) Delegate is Unimplemented, as of a provider from before it.
type NetworkRuntime struct {
	networkruntimev1alpha1.UnimplementedNetworkRuntimeServer
	Identity
	backendFaults

	// Hosts is the provider's host-scoped state: its bindings, its
	// readiness per host, its incidents and its declaration. AssessHosts
	// reports from it, and a NetworkPlugin may take it as its Authority.
	Hosts *Bindings

	mu        sync.Mutex
	records   records
	commits   map[string]*networkruntimev1alpha1.CommitRequest
	released  map[string]released
	preferred map[string]string
	// fenced are the host addresses of every Fence, by subject.
	fenced fencedAddresses
	// missed are the reasons MissHost recorded, by subject.
	missed map[string]string
	// addressOf reads a host's address from a binding (ReadBindings).
	addressOf func(binding []byte) string
	// generations is FenceByGeneration; nil without. cut are the attachments that a
	// Fence which was OK covered.
	generations *Generations
	cut         map[string]bool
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
		records:   records{stored: map[string][]byte{}},
		commits:   map[string]*networkruntimev1alpha1.CommitRequest{},
		released:  map[string]released{},
		preferred: map[string]string{},
		missed:    map[string]string{},
		cut:       map[string]bool{},
		Identity: Identity{
			Provider: provider,
			Services: []string{networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName},
			// It records the addresses it is given (FencedHostAddresses). A
			// test of a provider without address fencing removes it.
			Capabilities: map[string]string{capability.AddressFencing: "true", capability.Delegation: "true"},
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

// MaxNetworkEpoch is the highest epoch the fake orders for a delegation, as a
// fabric with 32-bit sequence numbers does.
const MaxNetworkEpoch = math.MaxUint32

// Delegate records a cell's range of the subject's epochs.
func (f *NetworkRuntime) Delegate(_ context.Context, req *networkruntimev1alpha1.DelegateRequest) (*networkruntimev1alpha1.DelegateResponse, error) {
	return serve(&f.backendFaults, "Delegate", callID(req.GetSubject()), func() (*networkruntimev1alpha1.DelegateResponse, error) { return f.delegate(req) })
}

func (f *NetworkRuntime) delegate(req *networkruntimev1alpha1.DelegateRequest) (*networkruntimev1alpha1.DelegateResponse, error) {
	if err := f.supportsDelegation(); err != nil {
		return nil, err
	}
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	if err := subject.ValidateDelegation(req.GetDelegation(), MaxNetworkEpoch); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, err := f.load(subj)
	if err != nil {
		return nil, err
	}
	if err := rec.Delegate(req.GetDelegation()); err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.DelegateResponse{}, f.records.store(subj, rec)
}

// load is VolumeRuntime.load.
func (f *NetworkRuntime) load(subj string) (*subject.Record, error) {
	rec, err := f.records.load(subj)
	if err != nil {
		return nil, err
	}
	for id, c := range f.commits {
		if s, _, _ := f.live(id); s == subj && f.generations.cutOff(c.GetHost().GetGeneration(), id) {
			rec.CutOff(id)
		}
	}
	return rec, nil
}

// callID names s in HoldCall and FailCall.
func callID(s *corev1alpha1.NetworkSubject) string { return s.GetMachineId() + "/" + s.GetInterface() }

func (f *NetworkRuntime) Commit(_ context.Context, req *networkruntimev1alpha1.CommitRequest) (*networkruntimev1alpha1.CommitResponse, error) {
	return serve(&f.backendFaults, "Commit", callID(req.GetSubject()), func() (*networkruntimev1alpha1.CommitResponse, error) { return f.commit(req) })
}

func (f *NetworkRuntime) commit(req *networkruntimev1alpha1.CommitRequest) (*networkruntimev1alpha1.CommitResponse, error) {
	if req.GetAttachmentId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Commit needs an attachment_id")
	}
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, err := f.load(subj)
	if err != nil {
		return nil, err
	}
	if err := rec.CheckDelegation(req); err != nil {
		return nil, err
	}
	if f.generations != nil {
		if err := subject.ValidateGeneration(req.GetHost()); err != nil {
			return nil, err
		}
	}
	if err := f.generations.refuse(req.GetHost()); err != nil {
		return nil, err
	}
	if req.GetDelegation() != nil {
		if err := ValidHost(req.GetHost()); err != nil {
			return nil, err
		}
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}

	stored, exists := f.commits[req.GetAttachmentId()]
	if exists && !proto.Equal(stored.GetSubject(), req.GetSubject()) {
		return nil, eristatus.Conflict("attachment %s is already committed for another subject", req.GetAttachmentId())
	}
	if err := rec.Acquire(req); err != nil {
		return nil, err
	}
	if exists {
		// The fake keeps the binding it committed.
		if !sameGrant(stored, req) {
			return nil, eristatus.Conflict("attachment %s is already committed with a different binding or context", req.GetAttachmentId())
		}
		if f.generations != nil && !proto.Equal(stored.GetHost(), req.GetHost()) {
			return nil, eristatus.Conflict("attachment %s is already committed on host %s in generation %s", req.GetAttachmentId(), stored.GetHost().GetName(), stored.GetHost().GetGeneration())
		}
		return &networkruntimev1alpha1.CommitResponse{}, nil
	}
	at := ""
	if f.addressOf != nil {
		at = f.addressOf(req.GetBinding())
	}
	if err := f.Hosts.admitCommit(req.GetDelegation(), req.GetHost(), at); err != nil {
		return nil, err
	}
	if err := f.records.store(subj, rec); err != nil {
		return nil, err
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

// Withdraw withdraws an attachment, and with ends_delegation every one of that
// delegation. Without a delegation it never fails, like every cleanup verb.
func (f *NetworkRuntime) Withdraw(_ context.Context, req *networkruntimev1alpha1.WithdrawRequest) (*networkruntimev1alpha1.WithdrawResponse, error) {
	return serve(&f.backendFaults, "Withdraw", callID(req.GetSubject()), func() (*networkruntimev1alpha1.WithdrawResponse, error) { return f.withdraw(req) })
}

func (f *NetworkRuntime) withdraw(req *networkruntimev1alpha1.WithdrawRequest) (*networkruntimev1alpha1.WithdrawResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delegated := req.GetDelegation() != nil || req.GetEndsDelegation() != nil
	subj, err := networkSubject(req.GetSubject())
	if s, _, ok := f.live(req.GetAttachmentId()); ok && !delegated {
		subj, err = s, nil
	}
	if err != nil {
		if delegated {
			return nil, err
		}
		return &networkruntimev1alpha1.WithdrawResponse{}, nil
	}
	rec, err := f.records.load(subj)
	if err != nil {
		return nil, err
	}
	gone, err := rec.Release(req)
	if err != nil {
		return nil, err
	}
	if err := f.records.store(subj, rec); err != nil {
		return nil, err
	}
	for _, id := range gone {
		if s, epoch, ok := f.live(id); ok && s == subj {
			delete(f.commits, id)
			f.released[id] = released{subject: s, epoch: epoch}
		}
		if f.preferred[subj] == id {
			delete(f.preferred, subj)
		}
	}
	f.dropFenced(subj)
	return &networkruntimev1alpha1.WithdrawResponse{}, nil
}

// dropFenced ends the fabric's preference for a fenced attachment of subj. The
// caller holds f.mu.
func (f *NetworkRuntime) dropFenced(subj string) {
	if c, ok := f.commits[f.preferred[subj]]; ok && c.GetEpoch() <= f.records.state(subj).FencedUpTo {
		delete(f.preferred, subj)
	}
}

func (f *NetworkRuntime) Promote(_ context.Context, req *networkruntimev1alpha1.PromoteRequest) (*networkruntimev1alpha1.PromoteResponse, error) {
	return serve(&f.backendFaults, "Promote", callID(req.GetSubject()), func() (*networkruntimev1alpha1.PromoteResponse, error) { return f.promote(req) })
}

func (f *NetworkRuntime) promote(req *networkruntimev1alpha1.PromoteRequest) (*networkruntimev1alpha1.PromoteResponse, error) {
	want, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, err := f.records.load(want)
	if err != nil {
		return nil, err
	}
	if err := rec.CheckDelegation(req); err != nil {
		return nil, err
	}
	subj, epoch, err := holderOf(req.GetAttachmentId(), f.live, f.released)
	if err != nil {
		return nil, err
	}
	if subj != want || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s is committed for subject %s at epoch %d", req.GetAttachmentId(), subj, epoch)
	}
	if err := rec.Promote(req); err != nil {
		return nil, err
	}
	if err := f.records.store(subj, rec); err != nil {
		return nil, err
	}
	if _, ok := f.commits[req.GetAttachmentId()]; ok {
		f.preferred[subj] = req.GetAttachmentId()
	}
	return &networkruntimev1alpha1.PromoteResponse{}, nil
}

func (f *NetworkRuntime) Fence(_ context.Context, req *networkruntimev1alpha1.FenceRequest) (*networkruntimev1alpha1.FenceResponse, error) {
	return serve(&f.backendFaults, "Fence", callID(req.GetSubject()), func() (*networkruntimev1alpha1.FenceResponse, error) { return f.fence(req) })
}

func (f *NetworkRuntime) fence(req *networkruntimev1alpha1.FenceRequest) (*networkruntimev1alpha1.FenceResponse, error) {
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	if f.generations != nil {
		if err := subject.ValidateLost(req); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, err := f.records.load(subj)
	if err != nil {
		return nil, err
	}
	fenced, err := rec.Fence(req)
	if err != nil || !fenced {
		return &networkruntimev1alpha1.FenceResponse{}, err
	}
	if err := f.records.store(subj, rec); err != nil {
		return nil, err
	}
	f.dropFenced(subj)
	resp := &networkruntimev1alpha1.FenceResponse{}
	if f.generations != nil {
		resp.HostNotCutOff, err = f.endLost(subj, rec, req)
		return resp, err
	}
	f.fenced.record(subj, req.GetUpToEpoch(), req.GetHostAddresses())
	if len(req.GetHostAddresses()) > 0 {
		resp.HostNotCutOff = f.missed[subj]
	}
	return resp, nil
}

// endLost cuts off the attachments of subj up to the Fence's epoch, and ends the
// generations of the lost hosts that they were active on, also if the attachment was
// cut off before. missed says which host the request calls lost under another
// generation than the one on record, or not at all. A host it does not name at all is
// no miss once the attachment was cut off: the host was alive then. The caller holds
// f.mu.
func (f *NetworkRuntime) endLost(subj string, rec *subject.Record, req *networkruntimev1alpha1.FenceRequest) (missed string, err error) {
	ends, blocks, cut := map[string]bool{}, map[string]string{}, []string{}
	for id, c := range f.commits {
		if s, epoch, _ := f.live(id); s != subj || epoch > req.GetUpToEpoch() {
			continue
		}
		host, cell := c.GetHost(), c.GetDelegation().GetCellUid()
		active := rec.State().Holders[id].Mode != subject.MigrationTarget
		switch {
		case f.generations.isEnded(host.GetGeneration()):
			blocks[id] = host.GetGeneration()
		case active && (subject.Named(req, cell, host) || !f.cut[id] && subject.Lost(req, cell, host)):
			ends[host.GetGeneration()], blocks[id] = true, host.GetGeneration()
		case active && !req.GetCellLost() && (subject.Renamed(req, cell, host) || !f.cut[id] && len(req.GetLostHosts()) > 0):
			missed = fmt.Sprintf("attachment %s is on host %s in generation %s, which the request does not call lost", id, host.GetName(), host.GetGeneration())
			continue
		}
		cut = append(cut, id)
	}
	for _, generation := range slices.Sorted(maps.Keys(ends)) {
		if err := f.generations.end(generation); err != nil {
			return "", err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(blocks)) {
		if err := f.generations.block(blocks[id], id); err != nil {
			return "", err
		}
	}
	for _, id := range cut {
		f.cut[id] = true
	}
	return missed, nil
}

// FenceBySubject makes the fake a provider whose Fence cuts off a subject's old
// holders wherever they are (eri.ectobase.dev/subject-fencing): it needs no host
// to be named, and declares no address fencing. Call it before the fake serves.
func (f *NetworkRuntime) FenceBySubject() {
	f.SetCapability(capability.SubjectFencing, "true")
	f.SetCapability(capability.AddressFencing, "")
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

// StandingHostAddresses are those of FencedHostAddresses no Unfence ended.
func (f *NetworkRuntime) StandingHostAddresses(subj *corev1alpha1.NetworkSubject) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fenced.stand(callID(subj))
}

// Unfence ends address fences only: the watermark never lowers.
func (f *NetworkRuntime) Unfence(_ context.Context, req *networkruntimev1alpha1.UnfenceRequest) (*networkruntimev1alpha1.UnfenceResponse, error) {
	return serve(&f.backendFaults, "Unfence", callID(req.GetSubject()), func() (*networkruntimev1alpha1.UnfenceResponse, error) { return f.unfence(req) })
}

func (f *NetworkRuntime) unfence(req *networkruntimev1alpha1.UnfenceRequest) (*networkruntimev1alpha1.UnfenceResponse, error) {
	subj, err := networkSubject(req.GetSubject())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, err := f.records.load(subj)
	if err != nil {
		return nil, err
	}
	above, err := rec.Unfence(req)
	if err != nil {
		return nil, err
	}
	f.fenced.unfence(subj, above)
	return &networkruntimev1alpha1.UnfenceResponse{}, nil
}

// Restart models a new process on the same storage: what a backend stores
// survives it (attachments, and the epochs and delegation of each subject); the
// hosts it was asked about, and answers DropAnswers was to lose, do not. It is
// safe while the fake serves.
func (f *NetworkRuntime) Restart() {
	f.Identity.Restart()
	f.Hosts.restart()
	f.forgetDrops()
}

// Delegation returns the last delegation of subj, active or ended, nil if it
// never had one.
func (f *NetworkRuntime) Delegation(subj *corev1alpha1.NetworkSubject) *subject.DelegationState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.records.state(callID(subj)).Delegation
}

// AssessHosts reports the provider's readiness per host (Hosts), and keeps the
// hosts apart per cell_uid.
func (f *NetworkRuntime) AssessHosts(_ context.Context, req *networkruntimev1alpha1.AssessHostsRequest) (*networkruntimev1alpha1.AssessHostsResponse, error) {
	hosts := f.Hosts.assessFor(req.GetCellUid(), req.GetHosts())
	f.generations.assess(hosts)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fenced.shown {
		f.fenced.cutOff(req.GetHosts(), hosts)
	}
	return &networkruntimev1alpha1.AssessHostsResponse{Hosts: hosts}, nil
}

// ShowAddressFences is VolumeRuntime.ShowAddressFences.
func (f *NetworkRuntime) ShowAddressFences() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fenced.shown = true
}

// ReadBindings gives the fake what it cannot know of an opaque binding: the
// address of the host it was made on, "" if it names none. From then on a
// cell's Commit is CONFLICT unless that is an address its host was assessed
// with.
func (f *NetworkRuntime) ReadBindings(addressOf func(binding []byte) string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addressOf = addressOf
}
