// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package subject implements the ERI epoch rules (ERI spec §3): which holder
// may act on a subject at which epoch. Providers can embed a Tracker to get
// the contract right; ectobase's fakes are built on it.
package subject

import (
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// Mode is how a holder holds its subject.
type Mode int

const (
	// Active: the holder runs the subject.
	Active Mode = iota + 1
	// MigrationTarget: the holder receives a live migration and coexists with
	// the active holder until promoted.
	MigrationTarget
)

type holder struct {
	epoch int64
	mode  Mode
}

type state struct {
	active, target     int64
	activeID, targetID string
	fencedUpTo         int64
	holders            map[string]holder
}

// Tracker enforces the ERI epoch rules for many subjects. The zero value is
// ready to use and safe for concurrent use.
type Tracker struct {
	mu       sync.Mutex
	subjects map[string]*state
}

func (t *Tracker) state(subject string) *state {
	if t.subjects == nil {
		t.subjects = map[string]*state{}
	}
	s, ok := t.subjects[subject]
	if !ok {
		s = &state{holders: map[string]holder{}}
		t.subjects[subject] = s
	}
	return s
}

// admit applies rules 1–2: the fence watermark, then staleness.
func (s *state) admit(subject string, epoch int64) error {
	if epoch <= s.fencedUpTo {
		return eristatus.Fenced("subject %s is fenced up to epoch %d; epoch %d rejected", subject, s.fencedUpTo, epoch)
	}
	if epoch < s.active {
		return eristatus.StaleEpoch("subject %s is at epoch %d; epoch %d is stale", subject, s.active, epoch)
	}
	return nil
}

// Acquire registers holder id on subject at epoch in mode (ERI spec §3, rules 1–6).
func (t *Tracker) Acquire(subject, id string, epoch int64, mode Mode) error {
	if epoch < 1 {
		return status.Errorf(codes.InvalidArgument, "epoch must be at least 1, got %d", epoch)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(subject)

	if err := s.admit(subject, epoch); err != nil {
		return err
	}
	if h, ok := s.holders[id]; ok {
		if h.epoch == epoch && h.mode == mode {
			return nil
		}
		return eristatus.Conflict("holder %s already holds subject %s at epoch %d", id, subject, h.epoch)
	}

	switch mode {
	case Active:
		if epoch == s.active && s.activeID != "" {
			return eristatus.Conflict("subject %s already has an active holder %s at epoch %d", subject, s.activeID, epoch)
		}
		if s.target != 0 && epoch == s.target {
			return eristatus.Conflict("subject %s has migration target %s at epoch %d", subject, s.targetID, epoch)
		}
		s.active, s.activeID = epoch, id
		if s.target != 0 && s.target <= epoch {
			s.target, s.targetID = 0, ""
		}
	case MigrationTarget:
		if s.activeID == "" || epoch <= s.active {
			return eristatus.ModeConflict("a migration target needs an active holder at a lower epoch; subject %s is at epoch %d", subject, s.active)
		}
		if s.target != 0 {
			return eristatus.Conflict("subject %s already has migration target %s", subject, s.targetID)
		}
		s.target, s.targetID = epoch, id
	default:
		return status.Errorf(codes.InvalidArgument, "unknown grant mode %d", mode)
	}
	s.holders[id] = holder{epoch: epoch, mode: mode}
	return nil
}

// Use checks that registered holder id may still act on subject at epoch.
func (t *Tracker) Use(subject, id string, epoch int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(subject)
	h, ok := s.holders[id]
	if !ok {
		return status.Errorf(codes.NotFound, "holder %s of subject %s is unknown", id, subject)
	}
	if h.epoch != epoch {
		return eristatus.Conflict("holder %s holds subject %s at epoch %d, not %d", id, subject, h.epoch, epoch)
	}
	return s.admit(subject, epoch)
}

// Promote makes the migration target at epoch the active holder; the old
// active epoch becomes stale. Promoting the current active epoch again is a no-op.
func (t *Tracker) Promote(subject string, epoch int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(subject)
	if s.target == 0 && epoch == s.active && s.activeID != "" {
		return nil
	}
	if s.target != epoch {
		return eristatus.ModeConflict("subject %s has no migration target at epoch %d", subject, epoch)
	}
	if epoch <= s.fencedUpTo {
		return eristatus.Fenced("subject %s is fenced up to epoch %d", subject, s.fencedUpTo)
	}
	s.active, s.activeID = s.target, s.targetID
	s.target, s.targetID = 0, ""
	return nil
}

// Release removes holder id. It never fails: cleanup must succeed for
// superseded, fenced, and unknown holders alike. The active epoch number is
// kept, so stale callers stay stale.
func (t *Tracker) Release(subject, id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(subject)
	delete(s.holders, id)
	if s.activeID == id {
		s.activeID = ""
	}
	if s.targetID == id {
		s.target, s.targetID = 0, ""
	}
}

// Fence revokes every holder of subject at or below upTo. The watermark
// never lowers except through Unfence.
func (t *Tracker) Fence(subject string, upTo int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(subject)
	if upTo > s.fencedUpTo {
		s.fencedUpTo = upTo
	}
}

// Unfence lifts subject's fence.
func (t *Tracker) Unfence(subject string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state(subject).fencedUpTo = 0
}
