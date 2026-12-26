// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"encoding/json"
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

const targetMode = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET

// volume is a backend that keeps its record as JSON: every call is after a
// restart. Its calls are those of the cell that has the epochs 11 to 20.
type volume struct {
	t      *testing.T
	stored []byte
}

func newVolume(t *testing.T) *volume {
	t.Helper()
	return volumeOf(t, heldBy())
}

func volumeOf(t *testing.T, st *subject.SubjectState) *volume {
	t.Helper()
	raw, err := json.Marshal(st)
	must(t, err)
	return &volume{t: t, stored: raw}
}

func (v *volume) call(verb func(*subject.Record) error) error {
	v.t.Helper()
	var st *subject.SubjectState
	if v.stored != nil {
		must(v.t, json.Unmarshal(v.stored, &st))
	}
	rec, err := subject.LoadWriterRecord("vol", st)
	must(v.t, err)
	err = verb(rec)
	after, jerr := json.Marshal(rec.State())
	must(v.t, jerr)
	if err == nil {
		v.stored = after
	} else if got := rec.State(); got != nil && st != nil && !reflect.DeepEqual(got, st) {
		v.t.Errorf("a refused call (%v) changed the record from %+v to %+v", err, st, got)
	}
	return err
}

func (v *volume) publish(epoch int64, mode corev1alpha1.GrantMode) error {
	v.t.Helper()
	req := publish(epoch)
	req.Mode = mode
	return v.call(func(r *subject.Record) error { return r.Acquire(req) })
}

func (v *volume) authorize(epoch int64) error {
	v.t.Helper()
	return v.bind(epoch, 1)
}

func (v *volume) bind(epoch, revision int64) error {
	v.t.Helper()
	req := authorize(epoch)
	req.BindingRevision = revision
	return v.call(func(r *subject.Record) error { return r.Authorize(req) })
}

func (v *volume) said(epoch, revision int64, outcome corev1alpha1.ReleaseOutcome) {
	v.t.Helper()
	must(v.t, v.call(func(r *subject.Record) error { r.Said(attachment(epoch), revision, outcome); return nil }))
}

func (v *volume) doubt(epoch int64) {
	v.t.Helper()
	must(v.t, v.call(func(r *subject.Record) error { r.Doubt(attachment(epoch), "h1"); return nil }))
}

// before checks the writer a Promote at epoch names; want is nil for none.
func (v *volume) before(epoch int64, want *volumeruntimev1alpha1.PreviousWriter, when string) {
	v.t.Helper()
	must(v.t, v.call(func(r *subject.Record) error {
		if got := r.PreviousWriter(epoch); !proto.Equal(got, want) {
			v.t.Errorf("the writer before epoch %d %s is %v, want %v", epoch, when, got, want)
		}
		return nil
	}))
}

func (v *volume) promote(epoch int64) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error {
		return r.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: attachment(epoch), Epoch: epoch, BindingRevision: 1, Delegation: ownCell})
	})
}

func (v *volume) release(req *volumeruntimev1alpha1.UnpublishRequest) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error { _, err := r.Release(req); return err })
}

func (v *volume) unpublish(epoch int64) error {
	v.t.Helper()
	return v.release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: attachment(epoch), Epoch: epoch, Delegation: ownCell})
}

func (v *volume) fence(upTo int64) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error {
		_, err := r.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: upTo, Delegation: ownCell})
		return err
	})
}

// centralsEnd is central's release of the grant the delegation was given with.
var centralsEnd = &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g", Epoch: 10, EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: "a1", UpToEpoch: 20}}

var required = reason(eristatus.ReasonReleaseRequired)

// TestWriterBesideOlderHolders: a holder at a lower epoch stays on record until it is
// released or fenced, and nobody writes before. No sequence of calls leads to
// three holders, so the record is given with them.
func TestWriterBesideOlderHolders(t *testing.T) {
	inUse := reason(eristatus.ReasonInUse)
	for name, end := range map[string]struct{ first, second func(*volume) error }{
		"released":            {func(v *volume) error { return v.unpublish(11) }, func(v *volume) error { return v.unpublish(12) }},
		"released, new first": {func(v *volume) error { return v.unpublish(12) }, func(v *volume) error { return v.unpublish(11) }},
		"fenced":              {func(v *volume) error { return v.fence(11) }, func(v *volume) error { return v.fence(12) }},
		"one each":            {func(v *volume) error { return v.fence(11) }, func(v *volume) error { return v.unpublish(12) }},
	} {
		t.Run(name, func(t *testing.T) {
			v := volumeOf(t, heldBy(11, 12, 13))
			checkExpect(t, v.authorize(13), inUse, "authorizing beside two older holders")
			checkExpect(t, v.release(centralsEnd), required, "ending the delegation beside three holders")
			must(t, end.first(v))
			checkExpect(t, v.authorize(13), inUse, "authorizing beside one older holder")
			must(t, end.second(v))
			checkExpect(t, v.authorize(13), ok, "authorizing alone")
		})
	}
}

// TestWriterPromote: Promote cuts nobody off.
func TestWriterPromote(t *testing.T) {
	for name, end := range map[string]func(*volume) error{
		"released": func(v *volume) error { return v.unpublish(11) },
		"fenced":   func(v *volume) error { return v.fence(11) },
	} {
		t.Run(name, func(t *testing.T) {
			v := newVolume(t)
			must(t, v.publish(11, activeMode))
			must(t, v.publish(12, targetMode))
			must(t, v.authorize(11))
			checkExpect(t, v.authorize(12), ok, "authorizing the target, which only reads yet")
			checkExpect(t, v.promote(12), required, "promoting beside the source")
			// Whoever gets RELEASE_REQUIRED fences the source, so a Promote that
			// has no target must not say it.
			checkExpect(t, v.promote(13), reason(eristatus.ReasonModeConflict), "promoting no target")

			must(t, end(v))
			// Between the two steps nobody writes, and nobody else comes in.
			if err := v.publish(11, activeMode); err == nil {
				t.Error("a delayed Publish brought the source back")
			}
			if err := v.publish(13, targetMode); err == nil {
				t.Error("a second target came in")
			}
			checkExpect(t, v.publish(12, targetMode), ok, "the target's repeated Publish")
			checkExpect(t, v.promote(12), ok, "promoting alone")
			checkExpect(t, v.promote(12), ok, "promoting again")
			checkExpect(t, v.authorize(12), ok, "authorizing the promoted target")
			checkExpect(t, v.unpublish(11), ok, "releasing the source again")
		})
	}

	st := heldBy(11, 12)
	st.Target, st.TargetID = 13, attachment(13)
	st.Holders[st.TargetID] = subject.HolderState{Epoch: 13, Mode: subject.MigrationTarget}
	v := volumeOf(t, st)
	must(t, v.unpublish(12))
	checkExpect(t, v.promote(13), required, "promoting beside a holder from before the source")
	must(t, v.fence(13))
	checkExpect(t, v.promote(13), reason(eristatus.ReasonFenced), "promoting a fenced target")
}

// TestWriterEndOfDelegation: the release of a base grant cuts none of the
// cell's holders off.
func TestWriterEndOfDelegation(t *testing.T) {
	for name, done := range map[string]func(*volume) error{
		"released by the cell": func(v *volume) error { return v.unpublish(12) },
		"fenced by the cell":   func(v *volume) error { return v.fence(12) },
		"fenced by central": func(v *volume) error {
			return v.call(func(r *subject.Record) error {
				_, err := r.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 20})
				return err
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			v := volumeOf(t, heldBy(12))
			checkExpect(t, v.release(centralsEnd), required, "ending the delegation beside the cell's holder")
			must(t, done(v))
			checkExpect(t, v.release(centralsEnd), ok, "ending the delegation")
			checkExpect(t, v.release(centralsEnd), ok, "ending it again")
			checkExpect(t, v.publish(20, activeMode), reason(eristatus.ReasonDelegationEnded), "acquiring in the ended range")
			var st subject.SubjectState
			must(t, json.Unmarshal(v.stored, &st))
			if st.FencedUpTo != 20 {
				t.Errorf("the ended range is fenced up to %d, want 20", st.FencedUpTo)
			}
		})
	}
}

// TestWriterTombstone: a release stands on a volume the backend never saw.
func TestWriterTombstone(t *testing.T) {
	v := &volume{t: t}
	must(t, v.release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: attachment(11), Epoch: 11}))
	must(t, v.call(func(r *subject.Record) error { return r.Delegate(delegated) }))
	checkExpect(t, v.publish(11, activeMode), reason(eristatus.ReasonConflict), "the Publish its Unpublish overtook")
	checkExpect(t, v.publish(12, activeMode), ok, "another attachment")
}

func TestWriterEnded(t *testing.T) {
	v := &volume{t: t}
	ended := func(holder, epoch int64) (is bool) {
		must(t, v.call(func(r *subject.Record) error {
			is = r.Ended(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: attachment(holder), Epoch: epoch})
			return nil
		}))
		return is
	}
	if ended(11, 11) {
		t.Error("an attachment of an unknown volume has ended")
	}
	v = volumeOf(t, heldBy(11, 12, 13))
	if ended(11, 11) || ended(12, 12) || ended(13, 11) {
		t.Error("a holder has ended")
	}
	must(t, v.unpublish(12))
	must(t, v.fence(11))
	if !ended(11, 11) || !ended(12, 12) || ended(13, 13) {
		t.Error("the fenced and the released holder have ended, the last has not")
	}
	// The record's epoch counts, not the one the caller gives.
	if ended(13, 11) {
		t.Error("a holder ended by the epoch of the request")
	}
}

func writer(epoch int64, fenced bool, outcome corev1alpha1.ReleaseOutcome) *volumeruntimev1alpha1.PreviousWriter {
	return &volumeruntimev1alpha1.PreviousWriter{AttachmentId: attachment(epoch), Epoch: epoch, Fenced: fenced, Outcome: outcome}
}

const (
	unspecified = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED
	flushed     = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	neverStaged = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED
	unsure      = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

// TestPreviousWriter: the record names the last holder that was allowed to
// write, and nobody else.
func TestPreviousWriter(t *testing.T) {
	v := newVolume(t)
	must(t, v.publish(11, activeMode))
	v.before(12, nil, "that was only published")
	must(t, v.authorize(11))
	v.before(12, writer(11, false, unspecified), "that was authorized")
	v.before(11, nil, "with nobody below it")

	must(t, v.publish(12, targetMode))
	must(t, v.unpublish(12))
	must(t, v.publish(13, targetMode))
	v.said(11, 1, flushed)
	must(t, v.unpublish(11))
	v.before(13, writer(11, false, flushed), "after a target that never wrote")
	must(t, v.promote(13))
	must(t, v.promote(13))
	v.before(13, writer(11, false, flushed), "after the Promote")
	v.before(14, writer(13, false, unspecified), "that was promoted")

	// The promoted one ends by a Fence, and the next one pushes out the first.
	must(t, v.fence(13))
	must(t, v.publish(14, activeMode))
	must(t, v.authorize(14))
	v.before(14, writer(13, true, unspecified), "that was fenced")
	v.before(13, nil, "that is no longer on record")
	v.said(11, 1, unsure)
	v.before(15, writer(14, false, unspecified), "after the word on one that is no longer on record")
}

// TestWriterBelowTheLast: two writers are enough on record, as nobody gets
// write access below the last one.
func TestWriterBelowTheLast(t *testing.T) {
	v := newVolume(t)
	must(t, v.publish(11, activeMode))
	must(t, v.authorize(11))
	must(t, v.unpublish(11))
	must(t, v.publish(12, activeMode))
	checkExpect(t, v.authorize(11), reason(eristatus.ReasonStaleEpoch), "authorizing an older holder")
	must(t, v.authorize(12))
	v.said(12, 1, flushed)
	stored := string(v.stored)
	must(t, v.authorize(12))
	if string(v.stored) != stored {
		t.Errorf("a repeated Authorize changed the record from %s to %s", stored, v.stored)
	}
}

// TestSaid: an outcome belongs to a binding, and gets no worse once every write
// is known to be in the volume.
func TestSaid(t *testing.T) {
	v := newVolume(t)
	must(t, v.publish(11, activeMode))
	must(t, v.bind(11, 2))
	for _, step := range []struct {
		revision   int64
		says, want corev1alpha1.ReleaseOutcome
	}{
		{1, flushed, unspecified}, {3, flushed, unspecified}, {2, unspecified, unspecified},
		{2, unsure, unsure}, {2, unspecified, unsure}, {2, flushed, flushed}, {2, unsure, flushed}, {2, neverStaged, flushed},
	} {
		v.said(11, step.revision, step.says)
		v.before(12, writer(11, false, step.want), "after "+step.says.String())
	}
	v.said(12, 2, unsure)
	must(t, v.bind(11, 1))
	v.before(12, writer(11, false, flushed), "after a delayed Authorize of an older binding")
	must(t, v.bind(11, 3))
	v.before(12, writer(11, false, unspecified), "with a later binding")
	v.said(11, 2, flushed)
	v.before(12, writer(11, false, unspecified), "after a late word on the binding before")
	v.said(11, 3, neverStaged)
	v.said(11, 3, unsure)
	v.before(12, writer(11, false, neverStaged), "after the last host's word")
}

// TestWritersState: writers are on record in version 3 only, and only a Record
// takes them.
func TestWritersState(t *testing.T) {
	stored := func(v *volume) (st subject.SubjectState) {
		must(t, json.Unmarshal(v.stored, &st))
		return st
	}
	v := newVolume(t)
	must(t, v.publish(11, activeMode))
	if st := stored(v); st.Version != 2 {
		t.Errorf("a state without writers has version %d, want 2", st.Version)
	}
	must(t, v.authorize(11))
	st := stored(v)
	if st.Version != 3 {
		t.Errorf("a state with writers has version %d, want 3", st.Version)
	}
	if err := subject.NewTracker(subject.BackendTier).Restore("vol", subject.SubjectState{Version: 3, Active: st.Active, ActiveID: st.ActiveID, Holders: st.Holders, Writers: st.Writers}); err == nil {
		t.Error("a Tracker took a state with writers")
	}
	for name, change := range map[string]func(*subject.SubjectState){
		"version 2":              func(st *subject.SubjectState) { st.Version = 2 },
		"no id":                  func(st *subject.SubjectState) { st.Writers[0].ID = "" },
		"epoch 0":                func(st *subject.SubjectState) { st.Writers[0].Epoch = 0 },
		"above the active epoch": func(st *subject.SubjectState) { st.Writers[0].Epoch = 12 },
		"twice":                  func(st *subject.SubjectState) { st.Writers = append(st.Writers, st.Writers[0]) },
	} {
		bad := stored(v)
		change(&bad)
		if _, err := subject.LoadWriterRecord("vol", &bad); err == nil {
			t.Errorf("%s: a record took writers %+v", name, bad.Writers)
		}
	}

	// A network's record has no use for them.
	rec := load(t, heldBy())
	must(t, rec.Acquire(publish(11)))
	must(t, rec.Authorize(authorize(11)))
	if st := rec.State(); len(st.Writers) != 0 {
		t.Errorf("a network's record has writers: %+v", st.Writers)
	}
}

// TestNetworkRecordPromotes: a network's Promote moves the address away from a
// source that holds it.
func TestNetworkRecordPromotes(t *testing.T) {
	rec := load(t, heldBy(11))
	target := publish(12)
	target.Mode = targetMode
	must(t, rec.Acquire(target))
	must(t, rec.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: attachment(12), Epoch: 12, Delegation: ownCell}))
}

// TestDoubt: a doubt about a holder stands in everybody's way until a Fence reaches it.
func TestDoubt(t *testing.T) {
	// beside is a volume whose holder at 11 may write, with a target at 12.
	beside := func(t *testing.T) *volume {
		v := newVolume(t)
		must(t, v.publish(11, activeMode))
		must(t, v.authorize(11))
		must(t, v.publish(12, targetMode))
		return v
	}

	t.Run("a doubt stays until a Fence", func(t *testing.T) {
		v := beside(t)
		checkExpect(t, v.promote(12), required, "promoting beside a holder")
		v.doubt(11)
		checkExpect(t, v.promote(12), reason(eristatus.ReasonReleaseUnsure), "promoting beside a doubt")
		must(t, v.fence(11))
		checkExpect(t, v.promote(12), ok, "promoting once a Fence reached the doubt")
	})
	t.Run("the end of a delegation", func(t *testing.T) {
		v := newVolume(t)
		must(t, v.publish(11, activeMode))
		must(t, v.authorize(11))
		checkExpect(t, v.release(centralsEnd), required, "ending beside a holder")
		v.doubt(11)
		checkExpect(t, v.release(centralsEnd), reason(eristatus.ReasonReleaseUnsure), "ending beside a doubt")
	})
	t.Run("who needs no doubt", func(t *testing.T) {
		v := beside(t)
		must(t, v.call(func(r *subject.Record) error {
			r.Doubt(attachment(12), "h1") // never wrote
			r.Doubt("nobody", "h1")
			for id, h := range r.State().Holders {
				if h.Doubt != "" {
					t.Errorf("a doubt about %s is on record", id)
				}
			}
			return nil
		}))
	})
}
