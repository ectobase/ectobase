// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"fmt"
	"maps"
	"slices"
)

// Held is what a backend keeps because of attachments, for a test that checks
// that nothing is left.
type Held struct {
	// Attachments are the ids of the attachments that may use the backend, sorted.
	Attachments []string
	// Blocks say, one line for each, whom the backend keeps cut off, sorted.
	Blocks []string
	// Blocked is how many blocks the backend ever made, also those that ended.
	Blocked int
}

// Held returns the attachments the fake publishes, and its blocks: the excluded
// clients, the fenced host addresses that no Unfence ended, and the attachments
// blocked by the generation of their host (Generations).
func (f *VolumeRuntime) Held() Held {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := Held{Attachments: slices.Sorted(maps.Keys(f.publications)), Blocked: f.exclusions + f.fenced.made}
	for name, c := range f.clients {
		if c.excluded {
			h.Blocks = append(h.Blocks, fmt.Sprintf("client %s of volume %s", name, c.volume))
		}
	}
	for volume, fences := range f.fenced.standing {
		for a := range fences {
			h.Blocks = append(h.Blocks, fmt.Sprintf("address %s at volume %s up to epoch %d", a.addr, volume, a.upTo))
		}
	}
	f.generations.addTo(&h)
	return h
}

// Held returns the attachments the fake committed, and those that it blocks by
// the generation of their host (Generations). A subject's watermark is a record
// that refuses old epochs, and no block.
func (f *NetworkRuntime) Held() Held {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := Held{Attachments: slices.Sorted(maps.Keys(f.commits))}
	f.generations.addTo(&h)
	return h
}

// addTo adds the blocks of g to h, and sorts them.
func (g *Generations) addTo(h *Held) {
	if g != nil {
		g.mu.Lock()
		defer g.mu.Unlock()
		for k := range g.blocked {
			h.Blocks = append(h.Blocks, fmt.Sprintf("attachment %s of generation %s", k.attachment, k.generation))
		}
		h.Blocked += len(g.done)
	}
	slices.Sort(h.Blocks)
}
