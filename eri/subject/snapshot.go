// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject

import (
	"errors"
	"fmt"
	"maps"
	"slices"
)

// String names the mode: "Active" or "MigrationTarget".
func (m Mode) String() string {
	switch m {
	case Active:
		return "Active"
	case MigrationTarget:
		return "MigrationTarget"
	default:
		return fmt.Sprintf("Mode(%d)", int(m))
	}
}

// MarshalText encodes a known mode by its name, so persisted state does not
// depend on the constants' values.
func (m Mode) MarshalText() ([]byte, error) {
	if m != Active && m != MigrationTarget {
		return nil, fmt.Errorf("subject: unknown mode %d", int(m))
	}
	return []byte(m.String()), nil
}

// UnmarshalText decodes a mode's name.
func (m *Mode) UnmarshalText(b []byte) error {
	switch string(b) {
	case "Active":
		*m = Active
	case "MigrationTarget":
		*m = MigrationTarget
	default:
		return fmt.Errorf("subject: unknown mode %q", b)
	}
	return nil
}

// HolderState is one registered holder in a SubjectState.
type HolderState struct {
	Epoch int64 `json:"epoch"`
	Mode  Mode  `json:"mode"`
	// Promoted: acquired as a MIGRATION_TARGET and promoted since; Mode is
	// Active.
	Promoted bool `json:"promoted,omitempty"`
}

// SubjectState is everything a Tracker keeps about one subject: what a
// provider must persist across restarts (package doc). Snapshot exports it
// and Restore imports it; it marshals to JSON.
type SubjectState struct {
	// Active is the active epoch; ActiveID its live holder, empty once that
	// holder is released (the epoch stays, so older callers stay stale).
	Active   int64  `json:"active,omitempty"`
	ActiveID string `json:"activeID,omitempty"`
	// Target and TargetID are the pending migration target, if any.
	Target   int64  `json:"target,omitempty"`
	TargetID string `json:"targetID,omitempty"`
	// FencedUpTo is the fence watermark.
	FencedUpTo int64 `json:"fencedUpTo,omitempty"`
	// Holders are the registered holders by id.
	Holders map[string]HolderState `json:"holders,omitempty"`
	// ReleasedIDs are the tombstoned holder ids, sorted.
	ReleasedIDs []string `json:"releasedIDs,omitempty"`
	// ReleasedTargets are the tombstoned target epochs, sorted.
	ReleasedTargets []int64 `json:"releasedTargets,omitempty"`
}

// Snapshot returns subject's state, and false for an unknown subject. It
// creates no state.
func (t *Tracker) Snapshot(subject string) (SubjectState, bool) {
	t.mustTier()
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.lookup(subject)
	if s == nil {
		return SubjectState{}, false
	}
	out := SubjectState{
		Active:          s.active,
		ActiveID:        s.activeID,
		Target:          s.target,
		TargetID:        s.targetID,
		FencedUpTo:      s.fencedUpTo,
		ReleasedIDs:     slices.Sorted(maps.Keys(s.releasedIDs)),
		ReleasedTargets: slices.Sorted(maps.Keys(s.releasedTargets)),
	}
	if len(s.holders) > 0 {
		out.Holders = make(map[string]HolderState, len(s.holders))
		for id, h := range s.holders {
			out.Holders[id] = HolderState{Epoch: h.epoch, Mode: h.mode, Promoted: h.promoted}
		}
	}
	return out, true
}

// Restore replaces subject's state with st, as Snapshot returned it. An
// inconsistent st is an error and changes nothing.
func (t *Tracker) Restore(subject string, st SubjectState) error {
	t.mustTier()
	if err := st.validate(); err != nil {
		return fmt.Errorf("subject %s: %w", subject, err)
	}
	s := &state{
		active:          st.Active,
		activeID:        st.ActiveID,
		target:          st.Target,
		targetID:        st.TargetID,
		fencedUpTo:      st.FencedUpTo,
		holders:         make(map[string]holder, len(st.Holders)),
		releasedIDs:     make(map[string]struct{}, len(st.ReleasedIDs)),
		releasedTargets: make(map[int64]struct{}, len(st.ReleasedTargets)),
	}
	for id, h := range st.Holders {
		s.holders[id] = holder{epoch: h.Epoch, mode: h.Mode, promoted: h.Promoted}
	}
	for _, id := range st.ReleasedIDs {
		s.releasedIDs[id] = struct{}{}
	}
	for _, e := range st.ReleasedTargets {
		s.releasedTargets[e] = struct{}{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.subjects[subject] = s
	return nil
}

// validate checks st's internal consistency: what Acquire, Promote and
// Release maintain.
func (st SubjectState) validate() error {
	if st.Active < 0 || st.Target < 0 || st.FencedUpTo < 0 {
		return errors.New("negative epoch")
	}
	for id, h := range st.Holders {
		if id == "" {
			return errors.New("a holder without an id")
		}
		if h.Epoch < 1 {
			return fmt.Errorf("holder %s at epoch %d", id, h.Epoch)
		}
		if h.Mode != Active && h.Mode != MigrationTarget {
			return fmt.Errorf("holder %s with unknown mode %d", id, int(h.Mode))
		}
	}
	if st.ActiveID != "" {
		h, ok := st.Holders[st.ActiveID]
		if !ok || h.Epoch != st.Active {
			return fmt.Errorf("active holder %s is not a holder at the active epoch %d", st.ActiveID, st.Active)
		}
	}
	if st.TargetID != "" {
		h, ok := st.Holders[st.TargetID]
		if !ok || h.Epoch != st.Target || h.Mode != MigrationTarget {
			return fmt.Errorf("target %s is not a MIGRATION_TARGET holder at epoch %d", st.TargetID, st.Target)
		}
	}
	return nil
}

// SubjectIDs returns the subjects t keeps state for, sorted.
func (t *Tracker) SubjectIDs() []string {
	t.mustTier()
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Sorted(maps.Keys(t.subjects))
}

// Forget drops subject's state, as if it had never been seen. A provider
// uses it to undo an Acquire whose side effects failed, together with
// Restore of the Snapshot taken before it.
func (t *Tracker) Forget(subject string) {
	t.mustTier()
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.subjects, subject)
}
