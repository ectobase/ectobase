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
// (core.HostIncarnation), and its blocks: one for each attachment, made when a call
// relies on the end for that attachment's volume or network interface. A fake runtime
// takes it with FenceByGeneration. Fakes that take the same one share a backend, as several
// VolumePools of one Ceph cluster do; fakes with one each share nothing. It
// survives every Restart. It is safe for concurrent use.
type Generations struct {
	mu sync.Mutex
	// ended are the names on record, and done the attachments whose block was seen in
	// effect once. Neither is ever taken back.
	ended map[string]bool
	done  map[blockKey]bool
	// blocked are the attachments the backend blocks now.
	blocked map[blockKey]bool
	stop    EndingStep
	// identities are the hosts' identities, by generation (Identity).
	identities map[string]string
}

// blockKey is an attachment by what it has under one generation.
type blockKey struct{ generation, attachment string }

// EndingStep is a moment of the end of a generation, or of a block that rests on it.
type EndingStep int

// The moments StopEnding stops at, in their order.
const (
	BeforeRecord EndingStep = iota + 1
	BeforeBlock
	BeforeReadBack
)

// NewGenerations returns the record of a backend that ended no generation yet.
func NewGenerations() *Generations {
	return &Generations{ended: map[string]bool{}, done: map[blockKey]bool{}, blocked: map[blockKey]bool{}, identities: map[string]string{}}
}

// end puts a generation on record as ended. That cuts off nobody.
func (g *Generations) end(generation string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stop == BeforeRecord && !g.ended[generation] {
		return status.Errorf(codes.Unavailable, "the end of generation %s is not on record", generation)
	}
	g.ended[generation] = true
	return nil
}

// block cuts off what attachment got under generation, or finishes that. It is nil
// only once that is in effect.
func (g *Generations) block(generation, attachment string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	key := blockKey{generation, attachment}
	if g.done[key] {
		return nil
	}
	if g.stop != BeforeBlock {
		g.blocked[key] = true
	}
	if g.stop == BeforeBlock || g.stop == BeforeReadBack {
		return status.Errorf(codes.Unavailable, "attachment %s is not cut off yet", attachment)
	}
	g.done[key] = true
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

// cutOff reports whether attachment counts as cut off because its generation has
// ended. It makes the block for that first, so the caller relies on it.
func (g *Generations) cutOff(generation, attachment string) bool {
	return g.isEnded(generation) && g.block(generation, attachment) == nil
}

// Blocked reports whether the backend blocks now what attachment got under
// generation.
func (g *Generations) Blocked(generation, attachment string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.blocked[blockKey{generation, attachment}]
}

// Ended returns the generations on record as ended, sorted.
func (g *Generations) Ended() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Sorted(maps.Keys(g.ended))
}

// Unblock is an operator who removes the backend's block of an attachment. The
// record stays.
func (g *Generations) Unblock(generation, attachment string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.blocked, blockKey{generation, attachment})
}

// StopEnding makes every end of a generation, and every block that rests on one,
// stop at a moment, as in a crash, until StopEnding(0).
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

// Accepts reports whether the network takes traffic of a host by its identity. An
// identity is the generation's, so this network cuts off more than it has to.
func (g *Generations) Accepts(identity string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for generation, i := range g.identities {
		if i == identity {
			return !g.ended[generation]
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
// hosts (eri.ectobase.dev/generation-fencing) on the backend whose record g is. The
// end of one cuts off nobody by itself: clients on other volumes write on until a
// call relies on the end for theirs.
// It then ignores host addresses. By default a fake ignores generations. Call it
// before the fake serves.
func (f *VolumeRuntime) FenceByGeneration(g *Generations) {
	f.generations = g
	f.SetCapability(capability.GenerationFencing, "true")
}

// FenceByGeneration is VolumeRuntime.FenceByGeneration. The fake no longer declares
// subject-fencing then.
func (f *NetworkRuntime) FenceByGeneration(g *Generations) {
	f.generations = g
	f.SetCapability(capability.GenerationFencing, "true")
	f.SetCapability(capability.SubjectFencing, "")
}

// withoutGeneration is host as a provider without the capability reads it.
func withoutGeneration(host *corev1alpha1.HostIncarnation) *corev1alpha1.HostIncarnation {
	if host == nil {
		return nil
	}
	return &corev1alpha1.HostIncarnation{Name: host.GetName(), Uid: host.GetUid()}
}
