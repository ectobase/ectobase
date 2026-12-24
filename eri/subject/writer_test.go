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
// restart.
type volume struct {
	t      *testing.T
	stored []byte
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

func (v *volume) publish(id string, epoch int64, mode corev1alpha1.GrantMode) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error {
		return r.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: id, Epoch: epoch, Mode: mode})
	})
}

func (v *volume) authorize(id string, epoch int64) error {
	v.t.Helper()
	return v.bind(id, epoch, 1)
}

func (v *volume) bind(id string, epoch, revision int64) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error {
		return r.Authorize(&volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: id, Epoch: epoch, Mode: activeMode, BindingRevision: revision})
	})
}

func (v *volume) said(id string, revision int64, outcome corev1alpha1.ReleaseOutcome) {
	v.t.Helper()
	must(v.t, v.call(func(r *subject.Record) error { r.Said(id, revision, outcome); return nil }))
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

func (v *volume) promote(id string, epoch int64) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error {
		return r.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: id, Epoch: epoch, BindingRevision: 1})
	})
}

func (v *volume) release(req *volumeruntimev1alpha1.UnpublishRequest) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error { _, err := r.Release(req); return err })
}

func (v *volume) unpublish(id string, epoch int64) error {
	v.t.Helper()
	return v.release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, Epoch: epoch})
}

func (v *volume) fence(upTo int64) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error {
		_, err := r.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: upTo})
		return err
	})
}

var required = reason(eristatus.ReasonReleaseRequired)

// TestWriterSuperseded: a holder that later acquires superseded stays on record
// until it is released or fenced, and nobody writes before.
func TestWriterSuperseded(t *testing.T) {
	for name, end := range map[string]struct{ first, second func(*volume) error }{
		"released":            {func(v *volume) error { return v.unpublish("a", 1) }, func(v *volume) error { return v.unpublish("b", 2) }},
		"released, new first": {func(v *volume) error { return v.unpublish("b", 2) }, func(v *volume) error { return v.unpublish("a", 1) }},
		"fenced":              {func(v *volume) error { return v.fence(1) }, func(v *volume) error { return v.fence(2) }},
		"one each":            {func(v *volume) error { return v.fence(1) }, func(v *volume) error { return v.unpublish("b", 2) }},
	} {
		t.Run(name, func(t *testing.T) {
			v := &volume{t: t}
			must(t, v.publish("a", 1, activeMode))
			must(t, v.authorize("a", 1))
			must(t, v.publish("b", 2, activeMode))
			must(t, v.publish("c", 3, activeMode))
			checkExpect(t, v.authorize("c", 3), required, "authorizing beside two superseded holders")
			must(t, end.first(v))
			checkExpect(t, v.authorize("c", 3), required, "authorizing beside one superseded holder")
			must(t, end.second(v))
			checkExpect(t, v.authorize("c", 3), ok, "authorizing alone")
		})
	}
}

// TestWriterPromote: Promote cuts nobody off.
func TestWriterPromote(t *testing.T) {
	for name, end := range map[string]func(*volume) error{
		"released": func(v *volume) error { return v.unpublish("source", 1) },
		"fenced":   func(v *volume) error { return v.fence(1) },
	} {
		t.Run(name, func(t *testing.T) {
			v := &volume{t: t}
			must(t, v.publish("source", 1, activeMode))
			must(t, v.publish("target", 2, targetMode))
			must(t, v.authorize("source", 1))
			checkExpect(t, v.authorize("target", 2), ok, "authorizing the target, which only reads yet")
			checkExpect(t, v.promote("target", 2), required, "promoting beside the source")
			// Whoever gets RELEASE_REQUIRED fences the source, so a Promote that
			// has no target must not say it.
			checkExpect(t, v.promote("target", 3), reason(eristatus.ReasonModeConflict), "promoting no target")

			must(t, end(v))
			// Between the two steps nobody writes, and nobody else comes in.
			if err := v.publish("source", 1, activeMode); err == nil {
				t.Error("a delayed Publish brought the source back")
			}
			if err := v.publish("other", 3, targetMode); err == nil {
				t.Error("a second target came in")
			}
			checkExpect(t, v.publish("target", 2, targetMode), ok, "the target's repeated Publish")
			checkExpect(t, v.promote("target", 2), ok, "promoting alone")
			checkExpect(t, v.promote("target", 2), ok, "promoting again")
			checkExpect(t, v.authorize("target", 2), ok, "authorizing the promoted target")
			checkExpect(t, v.unpublish("source", 1), ok, "releasing the source again")
		})
	}

	v := &volume{t: t}
	must(t, v.publish("older", 1, activeMode))
	must(t, v.publish("source", 2, activeMode))
	must(t, v.publish("target", 3, targetMode))
	must(t, v.unpublish("source", 2))
	checkExpect(t, v.promote("target", 3), required, "promoting beside a holder the source superseded")
	must(t, v.fence(3))
	checkExpect(t, v.promote("target", 3), reason(eristatus.ReasonFenced), "promoting a fenced target")
}

// TestWriterEndOfDelegation: the release of a base grant cuts none of the
// cell's holders off.
func TestWriterEndOfDelegation(t *testing.T) {
	end := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g", Epoch: 10, EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: "a1", UpToEpoch: 20}}
	for name, done := range map[string]func(*volume) error{
		"released by the cell": func(v *volume) error {
			return v.release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g.12", Epoch: 12, Delegation: ownCell})
		},
		"fenced by the cell": func(v *volume) error {
			return v.call(func(r *subject.Record) error {
				_, err := r.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 12, Delegation: ownCell})
				return err
			})
		},
		"fenced by central": func(v *volume) error { return v.fence(20) },
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(heldBy(12))
			must(t, err)
			v := &volume{t: t, stored: raw}
			checkExpect(t, v.release(end), required, "ending the delegation beside the cell's holder")
			must(t, done(v))
			checkExpect(t, v.release(end), ok, "ending the delegation")
			checkExpect(t, v.release(end), ok, "ending it again")
			checkExpect(t, v.publish("late", 20, activeMode), reason(eristatus.ReasonFenced), "acquiring in the ended range")
		})
	}
}

// TestWriterTombstone: a release stands on a volume the backend never saw.
func TestWriterTombstone(t *testing.T) {
	v := &volume{t: t}
	must(t, v.unpublish("a", 1))
	checkExpect(t, v.publish("a", 1, activeMode), reason(eristatus.ReasonConflict), "the Publish its Unpublish overtook")
	checkExpect(t, v.publish("b", 1, activeMode), ok, "another attachment")
}

func TestWriterEnded(t *testing.T) {
	v := &volume{t: t}
	ended := func(id string, epoch int64) (is bool) {
		must(t, v.call(func(r *subject.Record) error {
			is = r.Ended(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, Epoch: epoch})
			return nil
		}))
		return is
	}
	if ended("a", 1) {
		t.Error("an attachment of an unknown volume has ended")
	}
	must(t, v.publish("a", 1, activeMode))
	must(t, v.publish("b", 2, activeMode))
	must(t, v.publish("c", 3, activeMode))
	if ended("a", 1) || ended("b", 2) || ended("c", 1) {
		t.Error("a holder has ended")
	}
	must(t, v.unpublish("b", 2))
	must(t, v.fence(1))
	if !ended("a", 1) || !ended("b", 2) || ended("c", 3) {
		t.Error("the fenced and the released holder have ended, the last has not")
	}
	// The record's epoch counts, not the one the caller gives.
	if ended("c", 1) {
		t.Error("a holder ended by the epoch of the request")
	}
}

func writer(id string, epoch int64, fenced bool, outcome corev1alpha1.ReleaseOutcome) *volumeruntimev1alpha1.PreviousWriter {
	return &volumeruntimev1alpha1.PreviousWriter{AttachmentId: id, Epoch: epoch, Fenced: fenced, Outcome: outcome}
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
	v := &volume{t: t}
	must(t, v.publish("a", 1, activeMode))
	v.before(2, nil, "that was only published")
	must(t, v.authorize("a", 1))
	v.before(2, writer("a", 1, false, unspecified), "that was authorized")
	v.before(1, nil, "with nobody below it")

	must(t, v.publish("dropped", 2, targetMode))
	must(t, v.unpublish("dropped", 2))
	must(t, v.publish("b", 3, targetMode))
	v.said("a", 1, flushed)
	must(t, v.unpublish("a", 1))
	v.before(3, writer("a", 1, false, flushed), "after a target that never wrote")
	must(t, v.promote("b", 3))
	must(t, v.promote("b", 3))
	v.before(3, writer("a", 1, false, flushed), "after the Promote")
	v.before(4, writer("b", 3, false, unspecified), "that was promoted")

	// The promoted one ends by a Fence, and the next one pushes out the first.
	must(t, v.fence(3))
	must(t, v.publish("c", 4, activeMode))
	must(t, v.authorize("c", 4))
	v.before(4, writer("b", 3, true, unspecified), "that was fenced")
	v.before(3, nil, "that is no longer on record")
	v.said("a", 1, unsure)
	v.before(5, writer("c", 4, false, unspecified), "after the word on one that is no longer on record")
}

// TestWriterBelowTheLast: two writers are enough on record, as nobody gets
// write access below the last one.
func TestWriterBelowTheLast(t *testing.T) {
	v := &volume{t: t}
	must(t, v.publish("a", 1, activeMode))
	must(t, v.authorize("a", 1))
	must(t, v.publish("b", 2, activeMode))
	checkExpect(t, v.authorize("a", 1), reason(eristatus.ReasonStaleEpoch), "authorizing a superseded holder")
	must(t, v.unpublish("a", 1))
	must(t, v.authorize("b", 2))
	v.said("b", 1, flushed)
	stored := string(v.stored)
	must(t, v.authorize("b", 2))
	if string(v.stored) != stored {
		t.Errorf("a repeated Authorize changed the record from %s to %s", stored, v.stored)
	}
}

// TestSaid: an outcome belongs to a binding, and gets no worse once every write
// is known to be in the volume.
func TestSaid(t *testing.T) {
	v := &volume{t: t}
	must(t, v.publish("a", 1, activeMode))
	must(t, v.bind("a", 1, 2))
	for _, step := range []struct {
		revision   int64
		says, want corev1alpha1.ReleaseOutcome
	}{
		{1, flushed, unspecified}, {3, flushed, unspecified}, {2, unspecified, unspecified},
		{2, unsure, unsure}, {2, unspecified, unsure}, {2, flushed, flushed}, {2, unsure, flushed}, {2, neverStaged, flushed},
	} {
		v.said("a", step.revision, step.says)
		v.before(2, writer("a", 1, false, step.want), "after "+step.says.String())
	}
	v.said("b", 2, unsure)
	must(t, v.bind("a", 1, 1))
	v.before(2, writer("a", 1, false, flushed), "after a delayed Authorize of an older binding")
	must(t, v.bind("a", 1, 3))
	v.before(2, writer("a", 1, false, unspecified), "with a later binding")
	v.said("a", 2, flushed)
	v.before(2, writer("a", 1, false, unspecified), "after a late word on the binding before")
	v.said("a", 3, neverStaged)
	v.said("a", 3, unsure)
	v.before(2, writer("a", 1, false, neverStaged), "after the last host's word")
}

// TestWritersState: writers are on record in version 3 only, and only a Record
// takes them.
func TestWritersState(t *testing.T) {
	stored := func(v *volume) (st subject.SubjectState) {
		must(t, json.Unmarshal(v.stored, &st))
		return st
	}
	v := &volume{t: t}
	must(t, v.publish("a", 1, activeMode))
	if st := stored(v); st.Version != 1 {
		t.Errorf("a state without writers has version %d, want 1", st.Version)
	}
	must(t, v.authorize("a", 1))
	st := stored(v)
	if st.Version != 3 {
		t.Errorf("a state with writers has version %d, want 3", st.Version)
	}
	if err := subject.NewTracker(subject.BackendTier).Restore("vol", st); err == nil {
		t.Error("a Tracker took a state with writers")
	}
	for name, change := range map[string]func(*subject.SubjectState){
		"version 2":              func(st *subject.SubjectState) { st.Version = 2 },
		"no id":                  func(st *subject.SubjectState) { st.Writers[0].ID = "" },
		"epoch 0":                func(st *subject.SubjectState) { st.Writers[0].Epoch = 0 },
		"above the active epoch": func(st *subject.SubjectState) { st.Writers[0].Epoch = 2 },
		"twice":                  func(st *subject.SubjectState) { st.Writers = append(st.Writers, st.Writers[0]) },
	} {
		bad := stored(v)
		change(&bad)
		if _, err := subject.LoadWriterRecord("vol", &bad); err == nil {
			t.Errorf("%s: a record took writers %+v", name, bad.Writers)
		}
	}

	// A network's record has no use for them.
	rec := load(t, nil)
	must(t, rec.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: "a", Epoch: 1, Mode: activeMode}))
	must(t, rec.Authorize(&volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: "a", Epoch: 1, Mode: activeMode, BindingRevision: 1}))
	if st := rec.State(); len(st.Writers) != 0 {
		t.Errorf("a network's record has writers: %+v", st.Writers)
	}
}

// TestNetworkRecordPromotes: a network's Promote moves the address away from a
// source that holds it.
func TestNetworkRecordPromotes(t *testing.T) {
	rec := load(t, nil)
	must(t, rec.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: "source", Epoch: 1, Mode: activeMode}))
	must(t, rec.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: "target", Epoch: 2, Mode: targetMode}))
	must(t, rec.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: "target", Epoch: 2}))
}

// TestCutOff: a holder whose generation has ended stands in nobody's way, and a
// doubt about it does, until a Fence reaches it.
func TestCutOff(t *testing.T) {
	// call is volume.call after a load that says a is cut off.
	call := func(v *volume, verb func(*subject.Record) error) error {
		return v.call(func(r *subject.Record) error { r.CutOff("a"); r.CutOff("nobody"); return verb(r) })
	}
	authorize := func(epoch int64) func(*subject.Record) error {
		return func(r *subject.Record) error {
			return r.Authorize(&volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: "b", Epoch: epoch, Mode: activeMode, BindingRevision: 1})
		}
	}
	doubt := func(r *subject.Record) error { r.Doubt("a", "h1"); return nil }
	// beside is a volume whose a may write, and b is published above it.
	beside := func(t *testing.T, mode corev1alpha1.GrantMode) *volume {
		v := &volume{t: t}
		must(t, v.publish("a", 1, activeMode))
		must(t, v.authorize("a", 1))
		must(t, v.publish("b", 2, mode))
		return v
	}

	t.Run("AuthorizeHost", func(t *testing.T) {
		v := beside(t, activeMode)
		checkExpect(t, v.authorize("b", 2), reason(eristatus.ReasonReleaseRequired), "authorizing beside a holder")
		checkExpect(t, call(v, authorize(2)), ok, "authorizing beside one that is cut off")
		// Somebody wrote since: a doubt changes nothing for them.
		must(t, call(v, doubt))
		checkExpect(t, call(v, authorize(2)), ok, "authorizing again after a doubt that came too late")
	})
	t.Run("a doubt stays until a Fence", func(t *testing.T) {
		v := beside(t, activeMode)
		must(t, call(v, doubt))
		checkExpect(t, call(v, authorize(2)), reason(eristatus.ReasonReleaseUnsure), "authorizing beside a doubt")
		checkExpect(t, v.authorize("b", 2), reason(eristatus.ReasonReleaseUnsure), "authorizing beside a doubt about one that may still write")
		must(t, v.call(func(r *subject.Record) error {
			_, err := r.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 1})
			return err
		}))
		checkExpect(t, v.authorize("b", 2), ok, "authorizing once a Fence reached the doubt")
	})
	t.Run("Promote", func(t *testing.T) {
		promote := func(r *subject.Record) error {
			return r.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: "b", Epoch: 2})
		}
		v := beside(t, targetMode)
		checkExpect(t, call(v, promote), ok, "promoting beside one that is cut off")
		v = beside(t, targetMode)
		must(t, call(v, doubt))
		checkExpect(t, call(v, promote), reason(eristatus.ReasonReleaseUnsure), "promoting beside a doubt")
	})
	t.Run("Delegate and a cell's calls", func(t *testing.T) {
		delegate := func(r *subject.Record) error {
			return r.Delegate(&corev1alpha1.Delegation{AssignmentUid: "a1", CellUid: "c1", BaseEpoch: 10, UpToEpoch: 20, BaseAttachmentId: "g"})
		}
		held := func(t *testing.T) *volume {
			v := &volume{t: t}
			must(t, v.publish("a", 1, activeMode))
			must(t, v.authorize("a", 1))
			return v
		}
		v := held(t)
		checkExpect(t, v.call(delegate), reason(eristatus.ReasonInUse), "delegating beside a holder")
		checkExpect(t, call(v, delegate), ok, "delegating beside one that is cut off")
		acquire := func(r *subject.Record) error { return r.Acquire(publish(11)) }
		checkExpect(t, v.call(acquire), reason(eristatus.ReasonInUse), "a cell's acquire beside a holder")
		checkExpect(t, call(v, acquire), ok, "a cell's acquire beside one that is cut off")
		v = held(t)
		must(t, call(v, doubt))
		checkExpect(t, call(v, delegate), reason(eristatus.ReasonInUse), "delegating beside a doubt")
	})
	t.Run("the end of a delegation", func(t *testing.T) {
		end := func(r *subject.Record) error {
			_, err := r.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g", Epoch: 1, EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: "a1", UpToEpoch: 5}})
			return err
		}
		v := beside(t, activeMode)
		must(t, v.call(func(r *subject.Record) error {
			_, err := r.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "b", Epoch: 2})
			return err
		}))
		checkExpect(t, v.call(end), reason(eristatus.ReasonReleaseRequired), "ending beside a holder")
		must(t, call(v, doubt))
		checkExpect(t, call(v, end), reason(eristatus.ReasonReleaseUnsure), "ending beside a doubt")
	})
	t.Run("who needs no doubt", func(t *testing.T) {
		v := beside(t, targetMode)
		must(t, v.call(func(r *subject.Record) error {
			r.Doubt("b", "h1") // never wrote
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
