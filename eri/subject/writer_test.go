// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"encoding/json"
	"reflect"
	"testing"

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
	return v.call(func(r *subject.Record) error {
		return r.Authorize(&volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: id, Epoch: epoch, Mode: activeMode})
	})
}

func (v *volume) promote(id string, epoch int64) error {
	v.t.Helper()
	return v.call(func(r *subject.Record) error {
		return r.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: id, Epoch: epoch})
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

// TestNetworkRecordPromotes: a network's Promote moves the address away from a
// source that holds it.
func TestNetworkRecordPromotes(t *testing.T) {
	rec := load(t, nil)
	must(t, rec.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: "source", Epoch: 1, Mode: activeMode}))
	must(t, rec.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: "target", Epoch: 2, Mode: targetMode}))
	must(t, rec.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: "target", Epoch: 2}))
}
