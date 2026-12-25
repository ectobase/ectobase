// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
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
	// Doubt is the host that let go of it and could not say whether every write
	// arrived (Record.Doubt); empty for none.
	Doubt string `json:"doubt,omitempty"`
}

// SubjectStateVersion is the newest SubjectState schema. Restore rejects a
// higher version: it may carry state this code would drop. Version 2 added
// Delegation, version 3 Writers, version 4 a holder's Doubt, and version 5 Prepared;
// a state is written as the lowest version that has what is in it.
const SubjectStateVersion = 5

// DelegationState is a subject's last delegation (core.Delegation). In a record
// that only an EndedDelegation made, CellUID, BaseEpoch, BaseAttachmentID and
// ContextSHA256 are empty.
type DelegationState struct {
	AssignmentUID    string `json:"assignmentUID"`
	CellUID          string `json:"cellUID,omitempty"`
	BaseEpoch        int64  `json:"baseEpoch,omitempty"`
	UpToEpoch        int64  `json:"upToEpoch"`
	BaseAttachmentID string `json:"baseAttachmentID,omitempty"`
	// ContextSHA256 is the hex SHA-256 of the only context a cell's Commit may
	// carry; empty for none.
	ContextSHA256 string `json:"contextSHA256,omitempty"`
	// Ended: it is over, and never active again.
	Ended bool `json:"ended,omitempty"`
}

// WriterState is an attachment that was allowed to write: authorized on a host
// as an active holder, or promoted.
type WriterState struct {
	ID    string `json:"id"`
	Epoch int64  `json:"epoch"`
	// BindingRevision is the last binding it was authorized at, and Outcome what
	// the host of that binding said when it let go; unspecified without its word.
	BindingRevision int64                       `json:"bindingRevision,omitempty"`
	Outcome         corev1alpha1.ReleaseOutcome `json:"outcome,omitempty"`
}

// SubjectState is everything a Tracker keeps about one subject: what a
// provider must persist across restarts (package doc). Snapshot exports it
// and Restore imports it; it marshals to JSON.
type SubjectState struct {
	// Version is the schema version; 0 (a state written before the field
	// existed) is version 1.
	Version int `json:"version,omitempty"`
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
	// Delegation is the subject's last delegation, active or ended. Its
	// record goes only as the contract says (Delegation in core.proto).
	Delegation *DelegationState `json:"delegation,omitempty"`
	// Prepared is the last delegation that was given beside an active one and did not
	// become active itself: prepared, or ended. The same holds for its record.
	Prepared *DelegationState `json:"prepared,omitempty"`
	// Writers are the last two that were allowed to write, by epoch, released
	// and fenced ones too (LoadWriterRecord). Nobody gets write access below the
	// last one, so two are enough to say who wrote before the active holder.
	Writers []WriterState `json:"writers,omitempty"`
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
		Version:         1,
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
			out.Holders[id] = HolderState{Epoch: h.epoch, Mode: h.mode, Promoted: h.promoted, Doubt: h.doubt}
		}
	}
	if s.delegation != nil {
		d := *s.delegation
		out.Version, out.Delegation = 2, &d
	}
	if len(s.writers) > 0 {
		out.Version, out.Writers = 3, slices.Clone(s.writers)
	}
	for _, h := range s.holders {
		if h.doubt != "" {
			out.Version = 4
		}
	}
	if s.prepared != nil {
		p := *s.prepared
		out.Version, out.Prepared = 5, &p
	}
	return out, true
}

// Restore replaces subject's state with st, as Snapshot returned it. An
// inconsistent st is an error and changes nothing. So is one with a
// delegation: a Tracker does not know whose call it judges (LoadRecord does).
// Nor does it note who may write, or doubts it.
func (t *Tracker) Restore(subject string, st SubjectState) error {
	if st.Delegation != nil || st.Prepared != nil {
		return fmt.Errorf("subject %s has a delegation, which only a Record judges", subject)
	}
	if len(st.Writers) > 0 {
		return fmt.Errorf("subject %s has writers, which only a Record notes", subject)
	}
	for id, h := range st.Holders {
		if h.Doubt != "" {
			return fmt.Errorf("subject %s has a doubt about holder %s, which only a Record notes", subject, id)
		}
	}
	return t.restore(subject, st)
}

func (t *Tracker) restore(subject string, st SubjectState) error {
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
		writers:         slices.Clone(st.Writers),
	}
	for id, h := range st.Holders {
		s.holders[id] = holder{epoch: h.Epoch, mode: h.Mode, promoted: h.Promoted, doubt: h.Doubt}
	}
	for _, id := range st.ReleasedIDs {
		s.releasedIDs[id] = struct{}{}
	}
	for _, e := range st.ReleasedTargets {
		s.releasedTargets[e] = struct{}{}
	}
	if st.Delegation != nil {
		d := *st.Delegation
		s.delegation = &d
	}
	if st.Prepared != nil {
		p := *st.Prepared
		s.prepared = &p
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.subjects[subject] = s
	return nil
}

// validate checks st's internal consistency: what Acquire, Promote and
// Release maintain.
func (st SubjectState) validate() error {
	if st.Version > SubjectStateVersion {
		return fmt.Errorf("state version %d is newer than %d, the newest this code reads", st.Version, SubjectStateVersion)
	}
	if st.Version < 0 {
		return fmt.Errorf("state version %d", st.Version)
	}
	if st.Active < 0 || st.Target < 0 || st.FencedUpTo < 0 {
		return errors.New("negative epoch")
	}
	released := make(map[string]bool, len(st.ReleasedIDs))
	for _, id := range st.ReleasedIDs {
		released[id] = true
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
		if h.Promoted && h.Mode != Active {
			return fmt.Errorf("holder %s is promoted but still a MIGRATION_TARGET", id)
		}
		if h.Doubt != "" && (h.Mode != Active || st.Version < 4) {
			return fmt.Errorf("a doubt about holder %s, a %v, in state version %d", id, h.Mode, st.Version)
		}
		// Acquire raises the active epoch to every ACTIVE holder's.
		if h.Mode == Active && h.Epoch > st.Active {
			return fmt.Errorf("ACTIVE holder %s at epoch %d, above the active epoch %d", id, h.Epoch, st.Active)
		}
		if released[id] {
			return fmt.Errorf("holder %s is live and released", id)
		}
	}
	if st.ActiveID != "" {
		h, ok := st.Holders[st.ActiveID]
		if !ok || h.Epoch != st.Active || h.Mode != Active {
			return fmt.Errorf("active holder %s is not an ACTIVE holder at the active epoch %d", st.ActiveID, st.Active)
		}
	}
	if (st.Target == 0) != (st.TargetID == "") {
		return fmt.Errorf("target epoch %d and target id %q must be set together", st.Target, st.TargetID)
	}
	if st.TargetID != "" {
		h, ok := st.Holders[st.TargetID]
		if !ok || h.Epoch != st.Target || h.Mode != MigrationTarget {
			return fmt.Errorf("target %s is not a MIGRATION_TARGET holder at epoch %d", st.TargetID, st.Target)
		}
		if st.TargetID == st.ActiveID {
			return fmt.Errorf("holder %s is both the active holder and the target", st.TargetID)
		}
		if st.Target < st.Active {
			return fmt.Errorf("target epoch %d is below the active epoch %d", st.Target, st.Active)
		}
	}
	if st.Delegation != nil && st.Version < 2 {
		return fmt.Errorf("a delegation in state version %d", st.Version)
	}
	if err := st.validateWriters(); err != nil {
		return err
	}
	if err := st.Delegation.validate(st); err != nil {
		return err
	}
	return st.Prepared.validatePrepared(st)
}

func (st SubjectState) validateWriters() error {
	if len(st.Writers) > 0 && st.Version < 3 {
		return fmt.Errorf("writers in state version %d", st.Version)
	}
	if len(st.Writers) > 2 {
		return fmt.Errorf("%d writers, more than the last two", len(st.Writers))
	}
	last := int64(0)
	for _, w := range st.Writers {
		if w.ID == "" || w.Epoch <= last || w.Epoch > st.Active {
			return fmt.Errorf("writer %q at epoch %d after one at %d, with active epoch %d", w.ID, w.Epoch, last, st.Active)
		}
		last = w.Epoch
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
