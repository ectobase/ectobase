// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"crypto/rand"
	"maps"
	"slices"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// Generations is what one backend has on record of the host generations it ended
// (core.HostIncarnation), and its blocks. A fake runtime takes it with
// FenceByGeneration. Fakes that take the same one share a backend, as several
// VolumePools of one Ceph cluster do; fakes with one each share nothing. It
// survives every Restart. It is safe for concurrent use.
type Generations struct {
	mu sync.Mutex
	// ended are the names on record, and done those whose block was seen in effect
	// once. Neither is ever taken back.
	ended, done map[string]bool
	// blocked are the names the backend blocks now.
	blocked map[string]bool
	stop    EndingStep
	// identities are the hosts' identities, by generation (Identity).
	identities map[string]string
}

// EndingStep is a moment of the end of a generation.
type EndingStep int

// The moments StopEnding stops at, in their order.
const (
	BeforeRecord EndingStep = iota + 1
	BeforeBlock
	BeforeReadBack
)

// NewGenerations returns the record of a backend that ended no generation yet.
func NewGenerations() *Generations {
	return &Generations{ended: map[string]bool{}, done: map[string]bool{}, blocked: map[string]bool{}, identities: map[string]string{}}
}

// end ends a generation, or finishes that. It is nil only once the backend blocks
// it.
func (g *Generations) end(generation string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, step := range []struct {
		before EndingStep
		do     func()
	}{
		{BeforeRecord, func() { g.ended[generation] = true }},
		{BeforeBlock, func() { g.blocked[generation] = true }},
		{BeforeReadBack, func() { g.done[generation] = true }},
	} {
		if g.stop == step.before {
			return status.Errorf(codes.Unavailable, "the end of generation %s is not finished", generation)
		}
		step.do()
	}
	return nil
}

// isEnded reports whether a generation is on record as ended: it is refused.
func (g *Generations) isEnded(generation string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ended[generation]
}

// cutOff reports whether every binding of a generation counts as cut off. It
// finishes an end that some endpoint began.
func (g *Generations) cutOff(generation string) bool {
	if !g.isEnded(generation) {
		return false
	}
	g.mu.Lock()
	done := g.done[generation]
	g.mu.Unlock()
	return done || g.end(generation) == nil
}

// Blocked reports whether the backend blocks a generation now.
func (g *Generations) Blocked(generation string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.blocked[generation]
}

// Ended returns the generations on record as ended, sorted.
func (g *Generations) Ended() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Sorted(maps.Keys(g.ended))
}

// Unblock is an operator who removes the backend's block of a generation. The
// record stays.
func (g *Generations) Unblock(generation string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.blocked, generation)
}

// StopEnding makes every end of a generation stop at a moment, as in a crash,
// until StopEnding(0).
func (g *Generations) StopEnding(at EndingStep) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stop = at
}

// Identity is a network that gives each host generation an identity of its own:
// the same one within a generation, and none once it ended. A NetworkPlugin takes
// it as its IssueIdentity.
func (g *Generations) Identity(generation string) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ended[generation] {
		return "", status.Errorf(codes.PermissionDenied, "the network gives generation %s no identity", generation)
	}
	if g.identities[generation] == "" {
		g.identities[generation] = "identity-" + rand.Text()
	}
	return g.identities[generation], nil
}

// Accepts reports whether the network takes traffic of a host by its identity.
func (g *Generations) Accepts(identity string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for generation, i := range g.identities {
		if i == identity {
			return !g.blocked[generation]
		}
	}
	return false
}

// refuse is the refusal of a request of host, nil unless its generation is on
// record as ended.
func (g *Generations) refuse(host *corev1alpha1.HostIncarnation) error {
	if !g.isEnded(host.GetGeneration()) {
		return nil
	}
	return eristatus.GenerationEnded("the provider has ended generation %s of host %s", host.GetGeneration(), host.GetName())
}

// assess adds what the backend knows of the generations asked about.
func (g *Generations) assess(hosts []*corev1alpha1.HostReadiness) {
	for _, h := range hosts {
		h.GenerationEnded = g.isEnded(h.GetHost().GetGeneration())
	}
}

// FenceByGeneration makes the fake a provider that ends the generations of lost
// hosts (eri.ectobase.dev/generation-fencing) on the backend whose record g is.
// It then ignores host addresses. By default a fake ignores generations. Call it
// before the fake serves.
func (f *VolumeRuntime) FenceByGeneration(g *Generations) {
	f.generations = g
	f.SetCapability(capability.GenerationFencing, "true")
}

// FenceByGeneration is VolumeRuntime.FenceByGeneration.
func (f *NetworkRuntime) FenceByGeneration(g *Generations) {
	f.generations = g
	f.SetCapability(capability.GenerationFencing, "true")
	f.SetCapability(capability.AddressFencing, "")
}

// withoutGeneration is host as a provider without the capability reads it.
func withoutGeneration(host *corev1alpha1.HostIncarnation) *corev1alpha1.HostIncarnation {
	if host == nil {
		return nil
	}
	return &corev1alpha1.HostIncarnation{Name: host.GetName(), Uid: host.GetUid()}
}
