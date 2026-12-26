// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ectobase/ectobase/eri/subject"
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
	// HalfPromoted are the attachments that a Promote began to give the right to write
	// and did not finish with, sorted, as long as they are published.
	HalfPromoted []string
	// Contested say, one line for each, which volumes clients of more than one
	// attachment can write to now.
	Contested []string
	// Delegations say, one line for each, which cells still have a range of epochs, active or
	// prepared, sorted: until it is ended, the cell may take an attachment by it.
	Delegations []string
}

// delegations are those of the records that nobody ended.
func (r records) delegations() []string {
	var all []string
	for subj := range r.stored {
		st := r.state(subj)
		for _, d := range []*subject.DelegationState{st.Delegation, st.Prepared} {
			if d != nil && !d.Ended {
				all = append(all, fmt.Sprintf("%s for cell %s up to epoch %d", subj, d.CellUID, d.UpToEpoch))
			}
		}
	}
	slices.Sort(all)
	return all
}

// Held returns the attachments the fake publishes, and its blocks: the excluded
// clients, and the fenced host addresses that no Unfence ended.
func (f *VolumeRuntime) Held() Held {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := Held{Attachments: slices.Sorted(maps.Keys(f.publications)), Blocked: f.exclusions + f.fenced.made, Delegations: f.records.delegations()}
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
	slices.Sort(h.Blocks)
	writers := map[string]map[string]bool{}
	for name, c := range f.clients {
		if f.canWrite(name) {
			if writers[c.volume] == nil {
				writers[c.volume] = map[string]bool{}
			}
			writers[c.volume][c.attachment] = true
		}
	}
	for _, volume := range slices.Sorted(maps.Keys(writers)) {
		if by := slices.Sorted(maps.Keys(writers[volume])); len(by) > 1 {
			h.Contested = append(h.Contested, fmt.Sprintf("volume %s by attachments %s", volume, strings.Join(by, " and ")))
		}
	}
	for _, id := range slices.Sorted(maps.Keys(f.raising)) {
		if vol, _, ok := f.live(id); ok && f.records.state(vol).Holders[id].Mode == subject.MigrationTarget {
			h.HalfPromoted = append(h.HalfPromoted, id)
		}
	}
	return h
}

// Held returns the attachments the fake committed, and the delegations. A subject's
// watermark is a record that refuses old epochs, and no block.
func (f *NetworkRuntime) Held() Held {
	f.mu.Lock()
	defer f.mu.Unlock()
	return Held{Attachments: slices.Sorted(maps.Keys(f.commits)), Delegations: f.records.delegations()}
}
