// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// The requests a Record judges. The ERI messages of VolumeRuntime and
// NetworkRuntime implement them: a backend passes the request it was sent,
// so it cannot leave out whose call it is.
type (
	// GrantRequest is a request that takes, uses or promotes an attachment.
	GrantRequest interface {
		GetAttachmentId() string
		GetEpoch() int64
		GetDelegation() *corev1alpha1.DelegationRef
	}
	// AcquireRequest is a Publish or a Commit.
	AcquireRequest interface {
		GrantRequest
		GetMode() corev1alpha1.GrantMode
	}
	// AuthorizeRequest is an AuthorizeHost.
	AuthorizeRequest interface {
		AcquireRequest
		GetCellUid() string
		GetBindingRevision() int64
	}
	// ReleaseRequest is an Unpublish or a Withdraw.
	ReleaseRequest interface {
		GrantRequest
		GetEndsDelegation() *corev1alpha1.EndedDelegation
	}
	// FenceRequest is a Fence.
	FenceRequest interface {
		GetUpToEpoch() int64
		GetDelegation() *corev1alpha1.DelegationRef
		GetEndsDelegation() *corev1alpha1.EndedDelegation
	}
	// UnfenceRequest is an Unfence.
	UnfenceRequest interface {
		GetDelegation() *corev1alpha1.DelegationRef
	}
)

// Record is the durable value of one subject of a backend that cells may be
// delegated epochs of: its epochs and its last delegation. Every verb judges
// whose call the request is before it applies the epoch rules
// (core.Delegation; package doc). It serves one call of the backend, and is
// not safe for concurrent use.
type Record struct {
	name string
	t    *Tracker
	// writer: LoadWriterRecord.
	writer bool
}

// LoadRecord returns the record of subject name as State returned it; a nil
// st is a subject without one. name is used in messages only.
func LoadRecord(name string, st *SubjectState) (*Record, error) {
	r := &Record{name: name, t: NewTracker(BackendTier)}
	if st == nil {
		return r, nil
	}
	if err := r.t.restore(name, *st); err != nil {
		return nil, err
	}
	return r, nil
}

// LoadWriterRecord is LoadRecord for a subject that only one holder may write
// to: a volume. A VolumeRuntime uses it. Nobody gets write access while an
// earlier holder is neither released nor fenced, also one that a later
// acquire superseded: Authorize of an active holder, Promote, and the Release
// that ends a delegation then answer RELEASE_REQUIRED and change nothing. Every
// Release leaves a tombstone.
//
// Fenced is what the watermark says. The record does not know whether the
// exclusion is in effect yet: a backend that stores the watermark first, and may
// stop before the exclusion, itself refuses write access in between, also after
// a restart (VolumeRuntime.Fence).
//
// Release takes the caller's word. The backend asks for the host's before it
// (statement.Judge), unless Ended.
//
// A backend that ends host generations (core.HostIncarnation) says CutOff of the
// holders whose generation has ended, after every load: they stand in nobody's
// way any more. If one's host said UNSURE without a reason, it notes the Doubt:
// that stays, cut off or not, until a Fence reaches the holder's epoch, and
// answers RELEASE_UNSURE wherever RELEASE_REQUIRED would be the answer.
//
// The record notes who was ever allowed to write, and how that ended: Authorize
// of an active holder and Promote change it, Said adds the host's word, and
// PreviousWriter answers it.
// NeverWrote says of a migration target that it was not: its release needs
// nobody's word.
//
// A network has no such rule: its Promote moves the address away from a
// source that still holds it.
func LoadWriterRecord(name string, st *SubjectState) (*Record, error) {
	r, err := LoadRecord(name, st)
	if err != nil {
		return nil, err
	}
	r.writer = true
	return r, nil
}

// released refuses with RELEASE_REQUIRED while a holder below epoch is neither
// released, fenced nor cut off, on a writer record, and with RELEASE_UNSURE while
// there is a doubt about one.
func (r *Record) released(epoch int64) error {
	s := r.t.lookup(r.name)
	if !r.writer || s == nil {
		return nil
	}
	var open error
	for _, id := range slices.Sorted(maps.Keys(s.holders)) {
		switch h := s.holders[id]; {
		case h.epoch >= epoch || !s.left(id, h):
		case h.doubt != "":
			return eristatus.ReleaseUnsure("subject %s had holder %s at epoch %d on host %s, which let go without knowing whether every write arrived: only a Fence up to that epoch accepts it", r.name, id, h.epoch, h.doubt)
		case open == nil:
			open = eristatus.ReleaseRequired("subject %s has holder %s at epoch %d, neither released nor fenced", r.name, id, h.epoch)
		}
	}
	return open
}

// CutOff says that holder id can no longer write, because the generation of its
// host has ended. It is not part of State: the backend knows it from its record
// of ended generations, and says it once the block is in effect. A holder of
// another subject or none is no error.
func (r *Record) CutOff(id string) {
	if s := r.t.lookup(r.name); s != nil {
		if s.cutOff == nil {
			s.cutOff = map[string]struct{}{}
		}
		s.cutOff[id] = struct{}{}
	}
}

// Doubt notes that host let go of holder id and cannot say whether every write
// arrived: a statement that is UNSURE without a reason. The backend stores it
// before it answers RELEASE_UNSURE. It notes nothing if somebody at a higher
// epoch was allowed to write since, as that cannot be undone, nor of a holder
// that is no writer, released or fenced.
func (r *Record) Doubt(id, host string) {
	s := r.t.lookup(r.name)
	if s == nil || host == "" {
		return
	}
	h, held := s.holders[id]
	if !held || h.mode != Active || h.epoch <= s.fencedUpTo {
		return
	}
	if n := len(s.writers); n > 0 && s.writers[n-1].Epoch > h.epoch {
		return
	}
	h.doubt = host
	s.holders[id] = h
}

// wrote notes that holder id may write from now on, at a binding revision. A
// later binding has not ended yet, whatever the host of the one before said. A
// second writer of one epoch comes after the first was released, and replaces it.
func (r *Record) wrote(id string, epoch, revision int64) {
	if !r.writer {
		return
	}
	s, next := r.t.state(r.name), WriterState{ID: id, Epoch: epoch, BindingRevision: revision}
	if n := len(s.writers); n > 0 && s.writers[n-1].Epoch >= epoch {
		if last := s.writers[n-1]; last.Epoch == epoch && (last.ID != id || last.BindingRevision < revision) {
			s.writers[n-1] = next
		}
		return
	}
	s.writers = append(s.writers, next)
	s.writers = s.writers[max(0, len(s.writers)-2):]
}

// NeverWrote reports whether attachment id is a holder that was never allowed to
// write: a migration target without a Promote. A backend may release it without
// its host's word (VolumeRuntime.Unpublish), if it did not begin to raise its
// credential either: that it has to know itself, where it raises it before it
// stores the Promote. Ask before Release, which forgets the holder.
func (r *Record) NeverWrote(id string) bool {
	s := r.t.lookup(r.name)
	if s == nil {
		return false
	}
	h, held := s.holders[id]
	return held && h.mode == MigrationTarget
}

// Said notes what a valid statement about attachment id at a binding revision
// says: one that names or covers every client the backend recorded of that binding, taken
// by a Release or late. An unspecified outcome says nothing, one about another
// revision than the last counts for nothing, and nothing takes back that every
// write is in the volume.
func (r *Record) Said(id string, revision int64, outcome corev1alpha1.ReleaseOutcome) {
	s := r.t.lookup(r.name)
	if s == nil || outcome == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED {
		return
	}
	for i := range s.writers {
		w := &s.writers[i]
		if w.ID == id && w.BindingRevision == revision && w.Outcome != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED &&
			w.Outcome != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED {
			w.Outcome = outcome
		}
	}
}

// PreviousWriter is what a successful Promote at epoch answers: the last writer
// below it, nil if none is on record.
func (r *Record) PreviousWriter(epoch int64) *volumeruntimev1alpha1.PreviousWriter {
	s := r.t.lookup(r.name)
	if s == nil {
		return nil
	}
	for _, w := range slices.Backward(s.writers) {
		if w.Epoch < epoch {
			return &volumeruntimev1alpha1.PreviousWriter{AttachmentId: w.ID, Epoch: w.Epoch, Fenced: w.Epoch <= s.fencedUpTo, Outcome: w.Outcome}
		}
	}
	return nil
}

// Ended reports whether req's attachment is released or fenced already, so
// that its Release needs nobody's word.
func (r *Record) Ended(req ReleaseRequest) bool {
	s := r.t.lookup(r.name)
	if s == nil {
		return false
	}
	epoch := req.GetEpoch()
	if h, ok := s.holders[req.GetAttachmentId()]; ok {
		epoch = h.epoch
	}
	_, released := s.releasedIDs[req.GetAttachmentId()]
	return released || epoch <= s.fencedUpTo
}

// State is what the backend stores, in one write, before it answers OK. It is
// nil while there is nothing to store.
func (r *Record) State() *SubjectState {
	st, ok := r.t.Snapshot(r.name)
	if !ok {
		return nil
	}
	return &st
}

func (r *Record) delegation() *DelegationState {
	if s := r.t.lookup(r.name); s != nil {
		return s.delegation
	}
	return nil
}

// prepared is the delegation beside the active one, prepared or ended.
func (r *Record) prepared() *DelegationState {
	if s := r.t.lookup(r.name); s != nil {
		return s.prepared
	}
	return nil
}

// active: of a prepared one, that it did not end.
func (d *DelegationState) active() bool { return d != nil && !d.Ended }

// attachment is the id of the cell's attachment at epoch.
func (d *DelegationState) attachment(epoch int64) string {
	return d.BaseAttachmentID + "." + strconv.FormatInt(epoch, 10)
}

// isOf reports whether id is an attachment of the delegation given with grant
// base: that grant, or one of the cell's.
func isOf(base, id string) bool {
	if base == "" {
		return false
	}
	return id == base || strings.HasPrefix(id, base+".")
}

// ValidateDelegation checks a Delegate's delegation: InvalidArgument if a field
// is missing, the range is empty, or it ends above maxEpoch, the highest
// epoch the backend can order. A backend checks it before it looks the subject
// up.
func ValidateDelegation(d *corev1alpha1.Delegation, maxEpoch int64) error {
	switch {
	case d.GetAssignmentUid() == "" || d.GetCellUid() == "" || d.GetBaseAttachmentId() == "" || d.GetBaseEpoch() < 1:
		return status.Error(codes.InvalidArgument, "a delegation needs an assignment_uid, a cell_uid, a base_attachment_id and a base_epoch")
	case d.GetUpToEpoch() <= d.GetBaseEpoch():
		return status.Errorf(codes.InvalidArgument, "a delegation from epoch %d up to %d has no epoch", d.GetBaseEpoch(), d.GetUpToEpoch())
	case d.GetUpToEpoch() > maxEpoch:
		return status.Errorf(codes.InvalidArgument, "a delegation up to epoch %d: the highest epoch is %d", d.GetUpToEpoch(), maxEpoch)
	}
	return nil
}

// Delegate records d as the subject's active delegation, or as the prepared one if
// it is to take over from another. Repeating one is OK and changes nothing.
func (r *Record) Delegate(d *corev1alpha1.Delegation) error {
	if err := ValidateDelegation(d, math.MaxInt64); err != nil {
		return err
	}
	next := DelegationState{
		AssignmentUID: d.GetAssignmentUid(), CellUID: d.GetCellUid(),
		BaseEpoch: d.GetBaseEpoch(), UpToEpoch: d.GetUpToEpoch(), BaseAttachmentID: d.GetBaseAttachmentId(),
		ContextSHA256: contextSum(d.GetContext()),
	}
	last, prepared, from := r.delegation(), r.prepared(), d.GetHandoverFromAssignmentUid()
	if last.active() {
		if *last == next {
			return nil // of a prepared one: it took over
		}
		if from == "" || from != last.AssignmentUID {
			return r.delegatedToAnother()
		}
	}
	if prepared.active() {
		if from != "" && *prepared == next {
			return nil
		}
		return r.delegatedToAnother()
	}
	for _, d := range []*DelegationState{last, prepared} {
		if d != nil && next.BaseEpoch <= d.UpToEpoch {
			return eristatus.DelegationEnded("a delegation of subject %s up to epoch %d is on record; one from epoch %d is refused", r.name, d.UpToEpoch, next.BaseEpoch)
		}
	}
	if from != "" {
		if !last.active() {
			return eristatus.DelegationEnded("the delegation of subject %s to take over from has ended", r.name)
		}
		s := r.t.state(r.name)
		if err := s.admit(r.name, next.BaseEpoch); err != nil {
			return err
		}
		s.prepared = &next
		return nil
	}
	s := r.t.state(r.name)
	if err := s.admit(r.name, next.BaseEpoch); err != nil {
		return err
	}
	if next.BaseEpoch == s.active {
		return eristatus.StaleEpoch("subject %s was held at epoch %d; a delegation starts above it", r.name, s.active)
	}
	for id, h := range s.holders {
		if s.left(id, h) {
			return eristatus.InUse("subject %s has holder %s at epoch %d, neither released nor fenced", r.name, id, h.epoch)
		}
	}
	s.delegation = &next
	return nil
}

// contextSum is the ContextSHA256 of context.
func contextSum(context []byte) string {
	if len(context) == 0 {
		return ""
	}
	sum := sha256.Sum256(context)
	return hex.EncodeToString(sum[:])
}

func (r *Record) delegatedToAnother() error {
	return eristatus.DelegatedToAnother("subject %s is delegated, and not to the caller", r.name)
}

// delegated returns the delegation ref names, active or prepared, or refuses the
// cell's call. The active one goes first: an assignment whose prepared range ended may
// have a new one, active at once, as of a volume that was removed and added again.
func (r *Record) delegated(ref *corev1alpha1.DelegationRef) (*DelegationState, error) {
	d := r.delegation()
	if d.active() && d.names(ref) {
		return d, nil
	}
	if p := r.prepared(); p != nil && p.names(ref) {
		if p.Ended {
			return nil, eristatus.DelegationEnded("the delegation of subject %s has ended", r.name)
		}
		return p, nil
	}
	switch {
	case d == nil:
		return nil, eristatus.NotDelegated("subject %s is not delegated", r.name)
	case d.Ended:
		return nil, eristatus.DelegationEnded("the delegation of subject %s has ended", r.name)
	default:
		return nil, r.delegatedToAnother()
	}
}

// takesOver reports whether ref's delegation is prepared: with its first active
// holder it becomes the active one.
func (r *Record) takesOver(ref *corev1alpha1.DelegationRef) bool {
	p := r.prepared()
	return ref != nil && p.active() && p.names(ref)
}

// takeOver makes the prepared delegation the active one. Nothing is held under the
// one before: the caller checked that.
func (r *Record) takeOver() {
	s := r.t.state(r.name)
	s.delegation, s.prepared = s.prepared, nil
}

func (d *DelegationState) names(ref *corev1alpha1.DelegationRef) bool {
	return d.CellUID != "" && d.AssignmentUID == ref.GetAssignmentUid() && d.CellUID == ref.GetCellUid()
}

// covers checks that req, a cell's above the base epoch, names an epoch of d
// and the attachment of that epoch.
func (r *Record) covers(d *DelegationState, req GrantRequest) error {
	if req.GetEpoch() > d.UpToEpoch {
		return eristatus.DelegatedRangeExceeded(d.UpToEpoch, "subject %s is delegated up to epoch %d; epoch %d rejected", r.name, d.UpToEpoch, req.GetEpoch())
	}
	if want := d.attachment(req.GetEpoch()); req.GetAttachmentId() != want {
		return status.Errorf(codes.InvalidArgument, "the attachment of subject %s at epoch %d is %s, not %s", r.name, req.GetEpoch(), want, req.GetAttachmentId())
	}
	return nil
}

// CheckDelegation answers the delegation's rules for req alone and changes
// nothing. Acquire, Authorize and Promote ask it themselves; a backend with
// checks of its own before them asks it first, as it goes before every other
// rule.
func (r *Record) CheckDelegation(req GrantRequest) error {
	ref := req.GetDelegation()
	if ref == nil {
		if r.delegation().active() || r.prepared().active() {
			return r.delegatedToAnother()
		}
		return nil
	}
	d, err := r.delegated(ref)
	if err != nil {
		return err
	}
	if req.GetEpoch() <= d.BaseEpoch {
		return eristatus.StaleEpoch("subject %s is delegated above epoch %d; epoch %d is stale", r.name, d.BaseEpoch, req.GetEpoch())
	}
	if err := r.covers(d, req); err != nil {
		return err
	}
	if c, has := req.(interface{ GetContext() []byte }); has && contextSum(c.GetContext()) != d.ContextSHA256 {
		return status.Errorf(codes.InvalidArgument, "the context is not the one subject %s was delegated with", r.name)
	}
	return nil
}

// alone refuses a cell's call in mode at epoch while a holder at a lower one is
// neither released nor fenced. A higher epoch supersedes a holder of central's,
// which knows them all; a cell may have forgotten one (restored from a backup).
//
// A migration target comes beside the active holder, its source, and beside no
// other. It was admitted that way, so neither its source stands in the way of its
// later calls, nor does what is left of it once the target is promoted: who may
// write by then is what Promote and released say.
func (r *Record) alone(attachment string, epoch int64, mode Mode) error {
	s := r.t.state(r.name)
	if err := s.admit(r.name, epoch); err != nil {
		return err
	}
	if own, held := s.holders[attachment]; held && own.epoch == epoch && (own.mode == MigrationTarget || own.promoted) {
		return nil
	}
	for id, h := range s.holders {
		if h.epoch < epoch && s.left(id, h) && (mode != MigrationTarget || id != s.activeID) {
			return eristatus.InUse("subject %s has holder %s at epoch %d, neither released nor fenced", r.name, id, h.epoch)
		}
	}
	return nil
}

// Acquire makes req's attachment a holder (Publish, Commit): Tracker.Acquire.
func (r *Record) Acquire(req AcquireRequest) error {
	if err := r.CheckDelegation(req); err != nil {
		return err
	}
	var mode Mode
	switch req.GetMode() {
	case corev1alpha1.GrantMode_GRANT_MODE_ACTIVE:
		mode = Active
	case corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		mode = MigrationTarget
	default:
		return status.Errorf(codes.InvalidArgument, "grant mode %v is not allowed", req.GetMode())
	}
	if req.GetDelegation() != nil {
		if err := r.alone(req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
			return err
		}
	}
	if err := r.t.Acquire(r.name, req.GetAttachmentId(), req.GetEpoch(), mode); err != nil {
		return err
	}
	if mode == Active && r.takesOver(req.GetDelegation()) {
		r.takeOver()
	}
	return nil
}

// Authorize checks that req's attachment, a holder, may still act
// (AuthorizeHost): Tracker.Use, and on a writer record that no earlier holder
// of an active one is left. An active holder is a writer from then on, so the
// backend stores State before it issues the credential; nothing else changes.
func (r *Record) Authorize(req AuthorizeRequest) error {
	if err := r.CheckDelegation(req); err != nil {
		return err
	}
	if ref := req.GetDelegation(); ref != nil {
		if req.GetCellUid() != ref.GetCellUid() {
			return status.Errorf(codes.InvalidArgument, "a cell's AuthorizeHost names cell_uid %q, and its delegation %q", req.GetCellUid(), ref.GetCellUid())
		}
		if err := r.alone(req.GetAttachmentId(), req.GetEpoch(), Active); err != nil {
			return err
		}
	}
	if err := r.t.Use(r.name, req.GetAttachmentId(), req.GetEpoch()); err != nil {
		return err
	}
	if r.t.lookup(r.name).holders[req.GetAttachmentId()].mode == MigrationTarget {
		return nil // it does not write before its Promote
	}
	if err := r.released(req.GetEpoch()); err != nil {
		return err
	}
	r.wrote(req.GetAttachmentId(), req.GetEpoch(), req.GetBindingRevision())
	return nil
}

// Promote makes the migration target at req's epoch the active holder:
// Tracker.Promote. The backend checks that the target is req's attachment. On a
// writer record it is refused while an earlier holder is left, but only if it
// would succeed otherwise: who gets RELEASE_REQUIRED fences.
//
// Under a prepared delegation it makes that the active one, on any record only once
// no earlier holder is left.
func (r *Record) Promote(req GrantRequest) error {
	if err := r.CheckDelegation(req); err != nil {
		return err
	}
	id := ""
	if s := r.t.lookup(r.name); s != nil && s.targetID != "" && s.target == req.GetEpoch() && s.admit(r.name, s.target) == nil {
		if err := r.released(s.target); err != nil {
			return err
		}
		id = s.targetID
		if r.takesOver(req.GetDelegation()) {
			for other, h := range s.holders {
				if h.epoch < s.target && s.left(other, h) {
					return eristatus.ReleaseRequired("subject %s has holder %s at epoch %d, neither released nor fenced", r.name, other, h.epoch)
				}
			}
		}
	}
	if err := r.t.Promote(r.name, req.GetEpoch()); err != nil || id == "" {
		return err // or promoted before
	}
	if r.takesOver(req.GetDelegation()) {
		r.takeOver()
	}
	revision := int64(0)
	if b, has := req.(interface{ GetBindingRevision() int64 }); has {
		revision = b.GetBindingRevision()
	}
	r.wrote(id, req.GetEpoch(), revision)
	return nil
}

// Release releases req's attachment for good (Unpublish, Withdraw). With
// ends_delegation it ends that delegation too, and raises the watermark to its
// end, unless it was only prepared.
//
// It returns the ids the backend gives up, which it may never have seen: req's
// own, and with ends_delegation every holder up to that delegation's end. None
// means OK, and nothing to do. With ends_delegation the epochs up to
// State().FencedUpTo are fenced as well. A backend that enforces outside its
// record (a credential, a route) does so before it stores the record.
func (r *Record) Release(req ReleaseRequest) (released []string, err error) {
	ref, ends, id := req.GetDelegation(), req.GetEndsDelegation(), req.GetAttachmentId()
	if err := validEnds(ref, ends); err != nil {
		return nil, err
	}
	last := r.delegation()
	switch {
	case ends != nil:
		return r.releaseDelegation(id, ends)
	case ref == nil:
		for _, d := range []*DelegationState{last, r.prepared()} {
			if d.active() && isOf(d.BaseAttachmentID, id) {
				return nil, r.delegatedToAnother()
			}
		}
		if r.writer {
			r.t.Tombstone(r.name, id)
		} else {
			r.t.Release(r.name, id)
		}
		return []string{id}, nil
	case r.ownOfEnded(last, req), r.ownOfEnded(r.prepared(), req):
		// Fenced or released already, or it never wrote.
	default:
		d, err := r.delegated(ref)
		if err != nil {
			return nil, err
		}
		if req.GetEpoch() <= d.BaseEpoch {
			return nil, nil // released or fenced before d was accepted
		}
		if err := r.covers(d, req); err != nil {
			return nil, err
		}
	}
	// Also one the backend never saw: the acquire this call overtook stays out.
	r.t.Tombstone(r.name, id)
	return []string{id}, nil
}

// ownOfEnded reports whether req is of the cell's own attachment under d, ended.
func (r *Record) ownOfEnded(d *DelegationState, req ReleaseRequest) bool {
	return d != nil && d.Ended && d.names(req.GetDelegation()) && req.GetEpoch() > d.BaseEpoch && r.covers(d, req) == nil
}

// releaseDelegation is central's release of base grant id: it ends the delegation
// given with it, fences every epoch up to its end and releases what held one. On
// a writer record nothing may hold one any more. One that was only prepared, or that
// this record never saw above an active one, ends alone: whoever holds the subject
// below it stays.
//
// One that took over meanwhile is a valid one like any other. A writer record refuses
// its release while it has a holder, and any other record ends it, holders and all. So
// what keeps a cell that has the Machine from being cut off is that central releases a
// prepared delegation only once its own record says that nobody was sent there.
func (r *Record) releaseDelegation(id string, ends *corev1alpha1.EndedDelegation) ([]string, error) {
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "ends_delegation comes with the attachment_id of the base grant")
	}
	last, prepared, end := r.delegation(), r.prepared(), ends.GetUpToEpoch()
	if prepared != nil && prepared.AssignmentUID == ends.GetAssignmentUid() && prepared.UpToEpoch >= end {
		return r.releasePrepared(id), nil
	}
	if last.active() {
		if last.BaseEpoch > end {
			return nil, nil // a later one: the one released is over already
		}
		if last.AssignmentUID != ends.GetAssignmentUid() {
			switch {
			case prepared != nil && end > last.UpToEpoch && (end < prepared.BaseEpoch || prepared.Ended && end <= prepared.UpToEpoch):
				return nil, nil // one before the last that was prepared
			case end <= last.UpToEpoch || prepared.active():
				return nil, r.delegatedToAnother()
			}
			r.t.state(r.name).prepared = &DelegationState{AssignmentUID: ends.GetAssignmentUid(), UpToEpoch: end, Ended: true}
			r.t.Tombstone(r.name, id)
			return []string{id}, nil
		}
		end = max(end, last.UpToEpoch)
	}
	if err := r.released(end + 1); err != nil {
		return nil, err
	}
	if err := r.t.Fence(r.name, end); err != nil {
		return nil, err
	}
	s := r.t.state(r.name)
	s.endDelegation(ends)
	released := map[string]struct{}{id: {}}
	for _, holder := range r.endPrepared(end) {
		released[holder] = struct{}{}
	}
	for holder, h := range s.holders {
		if h.epoch <= end {
			released[holder] = struct{}{}
		}
	}
	for holder := range released {
		r.t.Release(r.name, holder)
	}
	return slices.Sorted(maps.Keys(released)), nil
}

// releasePrepared ends the prepared delegation, given with grant id, and releases what is
// held under it.
func (r *Record) releasePrepared(id string) []string {
	r.t.Release(r.name, id)
	released := append(r.releaseTargets(0), id)
	slices.Sort(released)
	return slices.Compact(released)
}

// endDelegation ends the active delegation, and records the one ends names,
// ended, unless there is a later one.
func (s *state) endDelegation(ends *corev1alpha1.EndedDelegation) {
	if s.delegation != nil {
		s.delegation.Ended = true
	}
	if ends != nil && (s.delegation == nil || ends.GetUpToEpoch() > s.delegation.UpToEpoch) {
		s.delegation = &DelegationState{AssignmentUID: ends.GetAssignmentUid(), UpToEpoch: ends.GetUpToEpoch(), Ended: true}
	}
}

// endPrepared ends the prepared delegation if the watermark upTo reaches its base epoch,
// and returns the targets that it releases for that: those above the watermark, which says
// of the others that they are over.
func (r *Record) endPrepared(upTo int64) []string {
	if p := r.prepared(); !p.active() || upTo < p.BaseEpoch {
		return nil
	}
	return r.releaseTargets(upTo)
}

// releaseTargets ends the prepared delegation, and releases and returns what is held
// under it above epoch: nobody could write there. It is done with the end, as nothing
// remembers them once another prepared delegation took its place. A backend that raises a
// target's credential before it stores the Promote has to see to one that it began to
// raise itself, as with NeverWrote.
func (r *Record) releaseTargets(above int64) []string {
	s := r.t.state(r.name)
	s.prepared.Ended = true
	var released []string
	for id, h := range s.holders {
		if h.epoch > above && isOf(s.prepared.BaseAttachmentID, id) {
			released = append(released, id)
		}
	}
	for _, id := range released {
		r.t.Release(r.name, id)
	}
	return released
}

// validEnds checks the ends_delegation of a call.
func validEnds(ref *corev1alpha1.DelegationRef, ends *corev1alpha1.EndedDelegation) error {
	switch {
	case ends == nil:
		return nil
	case ref != nil:
		return status.Error(codes.InvalidArgument, "a cell's call ends no delegation: delegation and ends_delegation are both set")
	case ends.GetAssignmentUid() == "" || ends.GetUpToEpoch() < 1:
		return status.Error(codes.InvalidArgument, "ends_delegation needs an assignment_uid and an up_to_epoch")
	}
	return nil
}

// Fence revokes every holder at or below req's up_to_epoch: Tracker.Fence.
// Central's, at or above the end of the active delegation, ends it, and from the
// base epoch of a prepared one on also that, with the targets under it.
//
// If fenced is false, the answer is OK and nothing changes: the backend does
// nothing with the request's host_addresses either.
func (r *Record) Fence(req FenceRequest) (fenced bool, err error) {
	ref, ends, upTo := req.GetDelegation(), req.GetEndsDelegation(), req.GetUpToEpoch()
	if err := validEnds(ref, ends); err != nil {
		return false, err
	}
	if ref != nil {
		d, err := r.delegated(ref)
		if err != nil {
			return false, err
		}
		if r.takesOver(ref) {
			return false, r.delegatedToAnother()
		}
		if upTo <= d.BaseEpoch {
			return false, nil // every older holder was released or fenced before d
		}
		if upTo >= d.UpToEpoch {
			return false, eristatus.DelegatedRangeExceeded(d.UpToEpoch, "subject %s is delegated up to epoch %d, which only central fences; a Fence up to %d rejected", r.name, d.UpToEpoch, upTo)
		}
		return true, r.t.Fence(r.name, upTo)
	}
	if ends.GetUpToEpoch() > upTo {
		return false, status.Errorf(codes.InvalidArgument, "a Fence up to epoch %d does not end a delegation up to %d", upTo, ends.GetUpToEpoch())
	}
	d := r.delegation()
	if d.active() && upTo >= d.BaseEpoch && upTo < d.UpToEpoch {
		return false, eristatus.DelegatedRangeNotCovered(d.UpToEpoch, "subject %s is delegated up to epoch %d; a Fence up to %d ends short of it", r.name, d.UpToEpoch, upTo)
	}
	if err := r.t.Fence(r.name, upTo); err != nil {
		return false, err
	}
	if !d.active() || upTo >= d.UpToEpoch {
		r.t.state(r.name).endDelegation(ends)
	}
	r.endPrepared(upTo)
	return true, nil
}

// Unfence answers which address fences req ends: those that Fences above epoch
// above set. For central that is every one. It lowers no watermark.
func (r *Record) Unfence(req UnfenceRequest) (above int64, err error) {
	ref := req.GetDelegation()
	if ref == nil {
		return 0, nil
	}
	d, err := r.delegated(ref)
	if err != nil {
		return 0, err
	}
	if r.takesOver(ref) {
		return 0, r.delegatedToAnother()
	}
	return d.BaseEpoch, nil
}

// Delete checks that the subject may go for good, with its record
// (DeleteVolume): IN_USE while it is delegated or has a holder. Only a subject
// whose name the backend refuses from then on may go. Any other keeps its record
// once it had a delegation.
func (r *Record) Delete() error {
	s := r.t.lookup(r.name)
	if s == nil {
		return nil
	}
	if s.delegation.active() || s.prepared.active() {
		return eristatus.InUse("subject %s is delegated", r.name)
	}
	for id := range s.holders {
		return eristatus.InUse("subject %s still has holder %s", r.name, id)
	}
	r.t.Forget(r.name)
	return nil
}

// validate checks a stored delegation against the epochs stored with it.
func (d *DelegationState) validate(st SubjectState) error {
	switch {
	case d == nil:
		return nil
	case d.AssignmentUID == "" || d.UpToEpoch < 1:
		return fmt.Errorf("delegation of assignment %q up to epoch %d", d.AssignmentUID, d.UpToEpoch)
	case d.Ended && st.FencedUpTo < d.UpToEpoch:
		return fmt.Errorf("the delegation up to epoch %d ended, but epochs are fenced up to %d only", d.UpToEpoch, st.FencedUpTo)
	case d.Ended:
		return nil
	case d.CellUID == "" || d.BaseAttachmentID == "" || d.BaseEpoch < 1 || d.UpToEpoch <= d.BaseEpoch:
		return fmt.Errorf("active delegation to cell %q from epoch %d up to %d, base attachment %q", d.CellUID, d.BaseEpoch, d.UpToEpoch, d.BaseAttachmentID)
	case st.FencedUpTo >= d.UpToEpoch || st.Active > d.UpToEpoch:
		return fmt.Errorf("the delegation up to epoch %d is active, but the subject is at epoch %d and fenced up to %d", d.UpToEpoch, st.Active, st.FencedUpTo)
	}
	return nil
}

// validatePrepared checks a stored delegation beside the active one. One that
// ended may end above the watermark: nobody ever held the subject actively under it.
func (d *DelegationState) validatePrepared(st SubjectState) error {
	switch {
	case d == nil:
		return nil
	case st.Version < 5:
		return fmt.Errorf("a prepared delegation in state version %d", st.Version)
	case d.AssignmentUID == "" || d.UpToEpoch < 1:
		return fmt.Errorf("prepared delegation of assignment %q up to epoch %d", d.AssignmentUID, d.UpToEpoch)
	case d.Ended:
		return nil
	case d.CellUID == "" || d.BaseAttachmentID == "" || d.BaseEpoch < 1 || d.UpToEpoch <= d.BaseEpoch:
		return fmt.Errorf("prepared delegation to cell %q from epoch %d up to %d, base attachment %q", d.CellUID, d.BaseEpoch, d.UpToEpoch, d.BaseAttachmentID)
	case st.Delegation == nil || st.Delegation.UpToEpoch >= d.BaseEpoch || st.FencedUpTo >= d.BaseEpoch || st.Active > d.BaseEpoch:
		return fmt.Errorf("the delegation from epoch %d is prepared, but the subject is at epoch %d and fenced up to %d", d.BaseEpoch, st.Active, st.FencedUpTo)
	}
	return nil
}
