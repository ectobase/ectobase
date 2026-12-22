// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"slices"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// HostAuthority is a provider's host-scoped authorization of node-tier
// requests (core.HostIncarnation): it answers whether host may use the
// attachment now, from what the provider knows of the attachment's
// committed binding, never from the caller. A fake VolumePlugin or
// NetworkPlugin with an Authority enforces host scope; without one it
// accepts any host, as before the contract.
type HostAuthority interface {
	// AuthorizeHost refuses with a host-scoped reason (eristatus) unless
	// host is the incarnation the attachment is bound to and nothing
	// covering the volume (empty for a network attachment), the host or
	// the provider stands in the way.
	AuthorizeHost(ctx context.Context, attachmentID, volumeID string, host *corev1alpha1.HostIncarnation) error
}

// The scopes of a fake integrity incident (design §4.26, FI2).
const (
	IncidentScopeVolume   = "Volume"
	IncidentScopeHost     = "Host"
	IncidentScopeProvider = "Provider"
)

// Bindings is a fake provider's HostAuthority: each attachment's committed
// binding as the provider learned it (Bind), its readiness per host
// incarnation, and its open integrity incidents by scope. A host the
// provider knows nothing of is Ready.
type Bindings struct {
	mu        sync.Mutex
	bound     map[string]*corev1alpha1.HostIncarnation
	notReady  map[string]string // host UID → reason
	excluded  map[string]bool   // host UID → a host-wide fence excludes it
	current   map[string]string // host name → its latest known incarnation
	incidents map[string]incident
	// noExclusion: the provider declares no exclusion guarantee.
	noExclusion bool
}

type incident struct {
	scope, target string
}

// NewBindings returns a HostAuthority with no binding: every request is
// refused until its attachment is bound.
func NewBindings() *Bindings {
	return &Bindings{bound: map[string]*corev1alpha1.HostIncarnation{}, notReady: map[string]string{},
		excluded: map[string]bool{}, current: map[string]string{}, incidents: map[string]incident{}}
}

// Bind records that attachmentID is committed to host.
func (b *Bindings) Bind(attachmentID string, host *corev1alpha1.HostIncarnation) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bound[attachmentID] = proto.CloneOf(host)
}

// Unbind forgets attachmentID's binding.
func (b *Bindings) Unbind(attachmentID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.bound, attachmentID)
}

// Bound returns attachmentID's binding, nil if none.
func (b *Bindings) Bound(attachmentID string) *corev1alpha1.HostIncarnation {
	b.mu.Lock()
	defer b.mu.Unlock()
	return proto.CloneOf(b.bound[attachmentID])
}

// SetReady makes the provider Ready for the host incarnation hostUID, or
// not Ready for reason.
func (b *Bindings) SetReady(hostUID string, ready bool, reason string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ready {
		delete(b.notReady, hostUID)
		return
	}
	b.notReady[hostUID] = reason
}

// SetExcluded makes a host-wide fence exclude the host incarnation hostUID,
// or releases it.
func (b *Bindings) SetExcluded(hostUID string, excluded bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.excluded[hostUID] = excluded
}

// SetIncarnation tells the provider host name's latest incarnation: any
// other of that name is refused.
func (b *Bindings) SetIncarnation(name, hostUID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.current[name] = hostUID
}

// OpenIncident opens the integrity incident id of scope over target: a
// volume id, a host UID, or nothing for the provider.
func (b *Bindings) OpenIncident(id, scope, target string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.incidents[id] = incident{scope: scope, target: target}
}

// CloseIncident closes the incident id.
func (b *Bindings) CloseIncident(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.incidents, id)
}

// AuthorizeHost implements HostAuthority.
func (b *Bindings) AuthorizeHost(_ context.Context, attachmentID, volumeID string, host *corev1alpha1.HostIncarnation) error {
	if err := ValidHost(host); err != nil {
		return err
	}
	switch bound := b.Bound(attachmentID); {
	case bound == nil:
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "attachment %s is bound to no host", attachmentID)
	case bound.GetName() != host.GetName():
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "attachment %s is bound to host %s, not %s", attachmentID, bound.GetName(), host.GetName())
	case bound.GetUid() != host.GetUid():
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonStaleHostIncarnation, "attachment %s is bound to host %s incarnation %s, not %s", attachmentID, host.GetName(), bound.GetUid(), host.GetUid())
	}
	return b.admit(volumeID, host)
}

// admit checks what stands between host and volumeID (empty for a network
// attachment), whatever is bound: a host-wide fence, a later incarnation,
// the provider's readiness for the host, and every incident that covers
// them.
func (b *Bindings) admit(volumeID string, host *corev1alpha1.HostIncarnation) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.excluded[host.GetUid()] {
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "a host-wide fence excludes host %s", host.GetName())
	}
	if uid, ok := b.current[host.GetName()]; ok && uid != host.GetUid() {
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonStaleHostIncarnation, "host %s is incarnation %s now, not %s", host.GetName(), uid, host.GetUid())
	}
	if reason, ok := b.notReady[host.GetUid()]; ok {
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonProviderNotReady, "the provider is not Ready for host %s: %s", host.GetName(), reason)
	}
	for id, in := range b.incidents {
		switch {
		case in.scope == IncidentScopeProvider,
			in.scope == IncidentScopeHost && in.target == host.GetUid(),
			in.scope == IncidentScopeVolume && volumeID != "" && in.target == volumeID:
			return eristatus.New(codes.FailedPrecondition, eristatus.ReasonIntegrityIncident, "integrity incident %s (%s) covers the request", id, in.scope)
		}
	}
	return nil
}

// ValidHost checks a request's host: a name and a UID.
func ValidHost(host *corev1alpha1.HostIncarnation) error {
	if host.GetName() == "" || host.GetUid() == "" {
		return status.Error(codes.InvalidArgument, "a host-scoped request names its host incarnation: a name and a UID")
	}
	return nil
}

// SetExclusion sets the provider's declaration: an exclusion guarantee
// (the default) or none.
func (b *Bindings) SetExclusion(provided bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.noExclusion = !provided
}

// Assess is the provider's assessment of each host (core.HostReadiness):
// Ready unless set otherwise; its fence integrity healthy unless a host
// incident of it or a provider-wide one is open, those listed.
func (b *Bindings) Assess(targets []*corev1alpha1.HostTarget) []*corev1alpha1.HostReadiness {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]*corev1alpha1.HostReadiness, 0, len(targets))
	for _, t := range targets {
		uid := t.GetHost().GetUid()
		r := &corev1alpha1.HostReadiness{Host: proto.CloneOf(t.GetHost()), Ready: true, ExclusionGuarantee: !b.noExclusion, FenceIntegrityHealthy: true}
		if reason, ok := b.notReady[uid]; ok {
			r.Ready, r.ReadyReason, r.Message = false, reason, "the provider is not Ready for the host"
		}
		ids := make([]string, 0, len(b.incidents))
		for id := range b.incidents {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			in := b.incidents[id]
			if in.scope == IncidentScopeProvider || in.scope == IncidentScopeHost && in.target == uid {
				r.FenceIntegrityHealthy = false
				r.Incidents = append(r.Incidents, &corev1alpha1.ProviderIncident{Id: id, Scope: in.scope})
			}
		}
		out = append(out, r)
	}
	return out
}

// VolumeRestricted names an open incident that covers volumeID (its own,
// or a provider-wide one), "" if none: the provider refuses new access to
// the volume (design §4.26, FI3).
func (b *Bindings) VolumeRestricted(volumeID string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, in := range b.incidents {
		if in.scope == IncidentScopeProvider || in.scope == IncidentScopeVolume && in.target == volumeID {
			return id
		}
	}
	return ""
}
