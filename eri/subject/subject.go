// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package subject implements the ERI epoch rules (ERI spec §3, as revised by
// §7): which holder may act on a subject at which epoch.
//
// Tracker is an in-memory reference implementation. ectobase's fakes are
// built on it, and a provider may embed it to get the rules right, but it
// forgets everything when the process exits. A real provider must persist,
// across restarts, at least each subject's fence watermark, its active epoch
// and its tombstones (released holder ids and released target epochs).
// Losing any of these opens a fencing hole: a restarted provider would admit
// a stale, fenced or rolled-back holder that it had already turned away.
// Snapshot exports a subject's state (SubjectState marshals to JSON) and
// Restore imports it, so a provider can persist exactly that.
//
// # Releases that overtake their acquire
//
// A release names a holder id. When the subject is known (it has state), a
// release of an id that was never acquired still tombstones that id, so a
// delete that overtook its own create (DeleteMachine(y@7), then
// CreateMachine(y@7)) ends in CONFLICT instead of resurrecting the holder.
// When the subject is unknown, the release creates no state (ERI spec §7.9),
// so a reordered acquire on a subject with no earlier history still succeeds.
// This residual gap is accepted: the resurrected holder is an orphan that any
// newer epoch supersedes, and the caller must reconcile it away (e.g. a
// computelet diffing the host's observed state against its grants).
//
// # Backends with delegation
//
// A backend that offers eri.ectobase.dev/delegation (a VolumeRuntime or a
// NetworkRuntime) uses Record, one per subject, and no Tracker. A Record's
// verbs take the ERI request itself, find out from it whose call it is, and ask
// the delegation (core.Delegation) before the epoch rules. There is no verb
// without that check, and Tracker.Restore refuses a state with a delegation, so
// a verb still on a Tracker fails instead of passing it by.
//
//	rec, err := subject.LoadWriterRecord(volumeID, stored.Subject) // nil: no record yet
//	if err := rec.Acquire(req); err != nil {                 // req: the PublishRequest
//		return nil, err
//	}
//	// ... the backend's own rules ...
//	stored.Subject = rec.State()
//	// one conditional write of stored, then the answer
//
// What a backend does:
//
//   - A VolumeRuntime loads a LoadWriterRecord, a NetworkRuntime a LoadRecord.
//   - It stores State in the same write as what it keeps itself of the subject,
//     conditional on the version it read. The delegation and the epochs are one
//     value. After an error it stores nothing.
//   - Its own checks come after the Record's. If one has to come earlier, it
//     asks CheckDelegation before that one.
//   - A VolumeRuntime stores State after an Authorize too, with the binding and
//     before the credential exists: it says who may write. It tells the Record
//     what a statement it took says (Said), and answers Promote with
//     PreviousWriter.
//   - It releases exactly the attachments Release returns, and leaves
//     host_addresses alone when Fence returns false.
//   - Where a holder is cut off by more than the record (a blocklist), it
//     excludes and verifies between the verb and the write.
//   - It never drops the record of a subject with a delegation, active or ended
//     (SubjectState.Delegation), unless the subject itself is gone and unknown
//     from then on (Delete).
//   - It checks what a Record cannot know: that the subject exists, the highest
//     epoch it can order (ValidateDelegation), the host's addresses.
package subject

import (
	"fmt"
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

// Tier is the ERI tier a Tracker enforces the rules for. The tiers differ only
// in when a MIGRATION_TARGET is admitted (ERI spec §7.3).
type Tier int

const (
	// NodeTier is a host-local service. It sees only its own holders, so a
	// MIGRATION_TARGET is admitted unless a local holder sits at or above its
	// epoch: the source of a cross-host migration lives on another host.
	NodeTier Tier = iota + 1
	// BackendTier is a shared system that sees both sides of a migration, so
	// a MIGRATION_TARGET needs a live active holder at a lower epoch (rule 6).
	BackendTier
)

func (t Tier) String() string {
	switch t {
	case NodeTier:
		return "node"
	case BackendTier:
		return "backend"
	default:
		return fmt.Sprintf("Tier(%d)", int(t))
	}
}

type holder struct {
	epoch int64
	mode  Mode
	// promoted records that the holder was acquired as a MIGRATION_TARGET and
	// then promoted: its mode is now Active, but re-acquiring it with its
	// original mode stays idempotent (ERI spec §7.4).
	promoted bool
	// doubt is HolderState.Doubt.
	doubt string
}

type state struct {
	active, target     int64
	activeID, targetID string
	fencedUpTo         int64
	holders            map[string]holder
	// releasedIDs are tombstones of released holders: they can never be
	// acquired again (ERI spec §7.5).
	releasedIDs map[string]struct{}
	// releasedTargets are tombstones of epochs whose MIGRATION_TARGET holder
	// was released: they can never be a target again (ERI spec §7.5).
	releasedTargets map[int64]struct{}
	// delegation is the last one; only a Record sets it.
	delegation *DelegationState
	// prepared is SubjectState.Prepared.
	prepared *DelegationState
	// writers are the last two of a writer record (SubjectState.Writers).
	writers []WriterState
	// cutOff are the holders Record.CutOff named. It is not stored.
	cutOff map[string]struct{}
}

// left reports whether holder id, at h, may still write, or may have lost a
// write nobody accepted yet: it is neither released nor fenced, and not cut off
// without a doubt. The target of a prepared delegation that ended never could, and
// its epoch may lie above the watermark. A backend that raises its credential before
// it stores the Promote has to see to one that it began to raise itself (NeverWrote).
func (s *state) left(id string, h holder) bool {
	if p := s.prepared; h.mode == MigrationTarget && p != nil && p.Ended && isOf(p.BaseAttachmentID, id) {
		return false
	}
	_, cutOff := s.cutOff[id]
	return h.epoch > s.fencedUpTo && (!cutOff || h.doubt != "")
}

// Tracker enforces the ERI epoch rules for many subjects of one tier. Create
// it with NewTracker: the tier changes the rules, so there is no usable zero
// value. A Tracker is safe for concurrent use.
type Tracker struct {
	tier     Tier
	mu       sync.Mutex
	subjects map[string]*state
}

// NewTracker returns an empty Tracker enforcing the rules of tier. It panics
// on an unknown tier.
func NewTracker(tier Tier) *Tracker {
	if tier != NodeTier && tier != BackendTier {
		panic(fmt.Sprintf("subject: unknown tier %d", int(tier)))
	}
	return &Tracker{tier: tier, subjects: map[string]*state{}}
}

// mustTier panics when t was not created by NewTracker.
func (t *Tracker) mustTier() {
	if t.tier != NodeTier && t.tier != BackendTier {
		panic("subject: Tracker must be created with NewTracker")
	}
}

// lookup returns subject's state, or nil if the subject is unknown. It never
// creates state.
func (t *Tracker) lookup(subject string) *state {
	return t.subjects[subject]
}

// state returns subject's state, creating it if needed.
func (t *Tracker) state(subject string) *state {
	s, ok := t.subjects[subject]
	if !ok {
		s = &state{
			holders:         map[string]holder{},
			releasedIDs:     map[string]struct{}{},
			releasedTargets: map[int64]struct{}{},
		}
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

// Acquire registers holder id on subject at epoch in mode. The rules are
// checked in order (ERI spec §3 rules 1–6, as revised by §7.3–§7.5):
//  1. FENCED at or below the fence watermark
//  2. STALE_EPOCH below the active epoch
//  3. the same id at the same epoch and mode is idempotent; a promoted holder
//     matches either mode
//  4. the same id with any difference, or a released id, is CONFLICT
//  5. ACTIVE above the active epoch supersedes it; another holder at the live
//     active epoch, or at the pending target's epoch, is CONFLICT
//  6. MIGRATION_TARGET at a released target epoch is MODE_CONFLICT; then
//     the tier's placement rule (MODE_CONFLICT), then a second, different
//     target is CONFLICT
func (t *Tracker) Acquire(subject, id string, epoch int64, mode Mode) error {
	t.mustTier()
	if epoch < 1 {
		return status.Errorf(codes.InvalidArgument, "epoch must be at least 1, got %d", epoch)
	}
	if mode != Active && mode != MigrationTarget {
		return status.Errorf(codes.InvalidArgument, "unknown grant mode %d", mode)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(subject)

	if err := s.admit(subject, epoch); err != nil {
		return err
	}
	if h, ok := s.holders[id]; ok {
		if h.epoch == epoch && (h.mode == mode || h.promoted) {
			return nil
		}
		return eristatus.Conflict("holder %s already holds subject %s at epoch %d", id, subject, h.epoch)
	}
	if _, released := s.releasedIDs[id]; released {
		return eristatus.Conflict("holder %s of subject %s was released and can't be acquired again", id, subject)
	}

	switch mode {
	case Active:
		if epoch == s.active && s.activeID != "" {
			return eristatus.Conflict("subject %s already has an active holder %s at epoch %d", subject, s.activeID, epoch)
		}
		if s.targetID != "" && epoch == s.target {
			return eristatus.Conflict("subject %s has migration target %s at epoch %d", subject, s.targetID, epoch)
		}
		s.active, s.activeID = epoch, id
		if s.targetID != "" && s.target <= epoch {
			s.target, s.targetID = 0, ""
		}
	case MigrationTarget:
		if _, released := s.releasedTargets[epoch]; released {
			return eristatus.ModeConflict("the migration target of subject %s at epoch %d was released; epoch %d can't be a target again", subject, epoch, epoch)
		}
		if err := t.placeTarget(s, subject, epoch); err != nil {
			return err
		}
		if s.targetID != "" {
			return eristatus.Conflict("subject %s already has migration target %s at epoch %d", subject, s.targetID, s.target)
		}
		s.target, s.targetID = epoch, id
	}
	s.holders[id] = holder{epoch: epoch, mode: mode}
	return nil
}

// placeTarget applies the tier's MIGRATION_TARGET placement rule (ERI spec
// §7.3). Staleness (rule 2) has already been checked, so a live active holder
// at or above epoch can only be at epoch itself.
func (t *Tracker) placeTarget(s *state, subject string, epoch int64) error {
	switch t.tier {
	case BackendTier:
		if s.activeID == "" || epoch <= s.active {
			return eristatus.ModeConflict("a migration target needs an active holder at a lower epoch; subject %s is at epoch %d", subject, s.active)
		}
	case NodeTier:
		if s.activeID != "" && epoch <= s.active {
			return eristatus.ModeConflict("subject %s has local holder %s at epoch %d; a migration target must be above it", subject, s.activeID, s.active)
		}
	}
	return nil
}

// Use checks that registered holder id may still act on subject at epoch. An
// unknown subject or holder is NotFound, and creates no state.
func (t *Tracker) Use(subject, id string, epoch int64) error {
	t.mustTier()
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.lookup(subject)
	if s == nil {
		return status.Errorf(codes.NotFound, "subject %s is unknown", subject)
	}
	h, ok := s.holders[id]
	if !ok {
		return status.Errorf(codes.NotFound, "holder %s of subject %s is unknown", id, subject)
	}
	if h.epoch != epoch {
		return eristatus.Conflict("holder %s holds subject %s at epoch %d, not %d", id, subject, h.epoch, epoch)
	}
	return s.admit(subject, epoch)
}

// Promote makes the migration target at epoch the active holder, so the old
// active epoch becomes stale, and flips the promoted holder's mode to Active
// (ERI spec §7.4). It is idempotent: promoting the current active epoch is a
// no-op whatever happened since: a new target acquired, or the promoted
// holder released. Checked in order: FENCED at or below the watermark,
// STALE_EPOCH below the active epoch, promotion of the target at epoch, a
// no-op at the active epoch, and otherwise MODE_CONFLICT (no target there).
// An unknown subject gains no state.
func (t *Tracker) Promote(subject string, epoch int64) error {
	t.mustTier()
	if epoch < 1 {
		return status.Errorf(codes.InvalidArgument, "epoch must be at least 1, got %d", epoch)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.lookup(subject)
	if s == nil {
		return eristatus.ModeConflict("subject %s has no migration target at epoch %d", subject, epoch)
	}
	if epoch <= s.fencedUpTo {
		return eristatus.Fenced("subject %s is fenced up to epoch %d", subject, s.fencedUpTo)
	}
	if epoch < s.active {
		return eristatus.StaleEpoch("subject %s is at epoch %d; promoting epoch %d is stale", subject, s.active, epoch)
	}
	if s.targetID != "" && s.target == epoch {
		h := s.holders[s.targetID]
		h.mode, h.promoted = Active, true
		s.holders[s.targetID] = h
		s.active, s.activeID = s.target, s.targetID
		s.target, s.targetID = 0, ""
		return nil
	}
	if epoch == s.active {
		return nil
	}
	return eristatus.ModeConflict("subject %s has no migration target at epoch %d", subject, epoch)
}

// Tombstone is Release, except that on an unknown subject it records the
// tombstone too: a provider that promises safe retry
// (eri.ectobase.dev/safe-retry, identity.proto) never lets an acquire that
// a release overtook take effect, also for a subject it never saw.
func (t *Tracker) Tombstone(subject, id string) {
	t.mustTier()
	t.mu.Lock()
	t.state(subject)
	t.mu.Unlock()
	t.Release(subject, id)
}

// Release removes holder id. It never fails: cleanup must succeed for
// superseded, fenced and unknown holders alike, and an unknown subject gains
// no state. A released holder is tombstoned, and so is the epoch of a
// released MIGRATION_TARGET (ERI spec §7.5). The active epoch number is kept,
// so stale callers stay stale.
//
// On a known subject, releasing an id that was never acquired tombstones it
// too, so a release that overtook its own acquire can't be undone by the
// delayed acquire. On an unknown subject nothing is recorded (§7.9): that
// reordering stays undetected (see the package doc).
func (t *Tracker) Release(subject, id string) {
	t.mustTier()
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.lookup(subject)
	if s == nil {
		return
	}
	s.releasedIDs[id] = struct{}{}
	if _, ok := s.holders[id]; !ok {
		return
	}
	delete(s.holders, id)
	if s.activeID == id {
		s.activeID = ""
	}
	if s.targetID == id {
		s.releasedTargets[s.target] = struct{}{}
		s.target, s.targetID = 0, ""
	}
}

// Fence revokes every holder of subject at or below upTo, which must be at
// least 1. The watermark never lowers.
func (t *Tracker) Fence(subject string, upTo int64) error {
	t.mustTier()
	if upTo <= 0 {
		return status.Errorf(codes.InvalidArgument, "fence epoch must be at least 1, got %d", upTo)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(subject)
	if upTo > s.fencedUpTo {
		s.fencedUpTo = upTo
	}
	return nil
}
