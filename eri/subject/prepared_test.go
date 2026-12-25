// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// prepared is heldBy(11) with a delegation from 21 to 30 beside it.
func prepared() *subject.SubjectState {
	st := heldBy(11)
	st.Version, st.Prepared = 5, &subject.DelegationState{AssignmentUID: "a2", CellUID: "c2", BaseEpoch: 21, UpToEpoch: 30, BaseAttachmentID: "h"}
	return st
}

func TestLoadRecordOfAPreparedDelegation(t *testing.T) {
	for what, change := range map[string]func(*subject.SubjectState){
		"prepared":                   func(*subject.SubjectState) {},
		"the active one has ended":   func(st *subject.SubjectState) { st.Delegation.Ended, st.FencedUpTo = true, 20 },
		"ended, above the watermark": func(st *subject.SubjectState) { st.Prepared.Ended = true },
		"ended, and never seen otherwise": func(st *subject.SubjectState) {
			*st.Prepared = subject.DelegationState{AssignmentUID: "a2", UpToEpoch: 30, Ended: true}
		},
	} {
		st := prepared()
		change(st)
		back := roundTrip(t, *st)
		if got := load(t, &back).State(); got.Prepared == nil || *got.Prepared != *st.Prepared {
			t.Errorf("%s: read back as %+v", what, got.Prepared)
		}
		if err := subject.NewTracker(subject.BackendTier).Restore("vol", *st); err == nil {
			t.Errorf("%s: a Tracker took it", what)
		}
	}
	for what, change := range map[string]func(*subject.SubjectState){
		"version 4":                func(st *subject.SubjectState) { st.Version = 4 },
		"no assignment":            func(st *subject.SubjectState) { st.Prepared.AssignmentUID = "" },
		"no cell":                  func(st *subject.SubjectState) { st.Prepared.CellUID = "" },
		"no base attachment":       func(st *subject.SubjectState) { st.Prepared.BaseAttachmentID = "" },
		"no range":                 func(st *subject.SubjectState) { st.Prepared.UpToEpoch = 21 },
		"beside none":              func(st *subject.SubjectState) { st.Delegation = nil },
		"in the active one's":      func(st *subject.SubjectState) { st.Prepared.BaseEpoch = 20 },
		"prepared, but fenced":     func(st *subject.SubjectState) { st.FencedUpTo, st.Delegation.Ended = 21, true },
		"held actively in between": func(st *subject.SubjectState) { st.Active, st.ActiveID = 22, "" },
		// One that was active and ended is damaged without its watermark, as before.
		"the active one ended, but not fenced": func(st *subject.SubjectState) { st.Delegation.Ended = true },
	} {
		st := prepared()
		change(st)
		if _, err := subject.LoadRecord("vol", st); err == nil {
			t.Errorf("%s: loaded %+v", what, st)
		}
	}
	if err := load(t, prepared()).Delete(); eristatus.Reason(err) != eristatus.ReasonInUse {
		t.Errorf("deleting a subject with a prepared delegation: %v", err)
	}
}

// TestPreparedDelegations sends the calls of two cells and of central, each of which may
// come late, again or out of order, in a random order and reads the record back after
// every one. Whoever may write does so alone, under the active delegation, a delegation
// that is over never comes back, and nobody holds the subject under it. The active one is never
// called ended, and what a cell released, or took as released, is never held again.
func TestPreparedDelegations(t *testing.T) {
	give := func(n int, from string) *corev1alpha1.Delegation {
		base := int64(10*n + 1)
		return &corev1alpha1.Delegation{AssignmentUid: fmt.Sprint("a", n), CellUid: fmt.Sprint("c", n%2), BaseAttachmentId: fmt.Sprint("g", n), BaseEpoch: base, UpToEpoch: base + 3,
			HandoverFromAssignmentUid: from}
	}
	all := []*corev1alpha1.Delegation{give(0, ""), give(1, "a0"), give(2, "a0"), give(2, "a1"), give(3, "a2"), give(3, "")}
	// Of a volume that was removed and added again: an assignment with a second range.
	again := give(4, "")
	again.AssignmentUid, again.CellUid = "a2", "c0"
	all = append(all, again, give(5, "a2"))
	second := []*corev1alpha1.Delegation{all[0], all[2], again, all[len(all)-1]} // half of the walks go there
	reached := map[string]int{}
	for seed := range uint64(6000) {
		rnd := rand.New(rand.NewPCG(seed, 1))
		var st *subject.SubjectState
		over, given, released, trace := map[int64]bool{}, map[int64]bool{}, map[string]bool{}, []string{}
		var writing string // the attachment that may write
		var under string   // its assignment
		for range 60 {
			rec, err := subject.LoadWriterRecord("vol", st)
			if err != nil {
				t.Fatalf("seed %d: %v\n%v", seed, err, trace)
			}
			d := all[min(rnd.IntN(len(all)), rnd.IntN(len(all)), rnd.IntN(len(all)))]
			if seed%2 == 1 {
				d = second[min(rnd.IntN(len(second)), rnd.IntN(len(second)))]
			}
			epoch := d.GetBaseEpoch() + 1 + rnd.Int64N(3)
			id, ref := fmt.Sprintf("%s.%d", d.GetBaseAttachmentId(), epoch), &corev1alpha1.DelegationRef{AssignmentUid: d.GetAssignmentUid(), CellUid: d.GetCellUid()}
			mode := []corev1alpha1.GrantMode{activeMode, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET}[rnd.IntN(2)]
			what, writer := "", ""
			switch op := rnd.IntN(16); {
			case op < 3:
				what = fmt.Sprintf("Delegate %s from %q", d.GetAssignmentUid(), d.GetHandoverFromAssignmentUid())
				err = rec.Delegate(d)
				given[d.GetUpToEpoch()] = given[d.GetUpToEpoch()] || err == nil
				if p := rec.State(); err == nil && d == again && p.Prepared != nil && p.Prepared.CellUID == again.GetCellUid() {
					reached["given again"]++
				}
			case op < 7:
				what = fmt.Sprint("Publish ", mode, " ", id)
				err = rec.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: id, Epoch: epoch, Mode: mode, Delegation: ref})
			case op < 9:
				what = "AuthorizeHost " + id
				err = rec.Authorize(&volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: id, Epoch: epoch, CellUid: d.GetCellUid(), Delegation: ref})
				if err == nil && rec.State().Holders[id].Mode == subject.Active {
					writer = id
				}
			case op < 11:
				what, writer = "Promote "+id, id
				err = rec.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: id, Epoch: epoch, Delegation: ref})
				if err == nil {
					reached["promoted"]++
				}
			case op < 13:
				what = "Unpublish " + id
				_, err = rec.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, Epoch: epoch, Delegation: ref})
				if err == nil && writing == id {
					writing = ""
				}
				switch eristatus.Reason(err) {
				case "", eristatus.ReasonDelegationEnded, eristatus.ReasonDelegatedToAnother:
					released[id] = released[id] || given[d.GetUpToEpoch()] // the cell asks no more
				}
			case op < 14:
				what = "Unpublish with the end of " + d.GetAssignmentUid()
				before, ids := subject.SubjectState{}, []string(nil)
				if s := rec.State(); s != nil {
					before = *s
				}
				ids, err = rec.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: d.GetBaseAttachmentId(), Epoch: d.GetBaseEpoch(),
					EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: d.GetAssignmentUid(), UpToEpoch: d.GetUpToEpoch()}})
				if err == nil {
					over[d.GetUpToEpoch()] = true
					if before.Prepared != nil && !before.Prepared.Ended && before.Prepared.UpToEpoch == d.GetUpToEpoch() {
						reached["withdrawn"]++
						if rec.State().FencedUpTo != before.FencedUpTo {
							t.Fatalf("seed %d: the release of a prepared delegation raised the watermark\n%v", seed, trace)
						}
					}
					for _, gone := range ids {
						if gone == writing {
							t.Fatalf("seed %d: %s ends %s, which may write\n%v", seed, what, gone, trace)
						}
					}
				}
			default:
				what = fmt.Sprint("Fence up to ", d.GetBaseEpoch())
				var fenced bool
				targeted := rec.State() != nil && rec.State().Target > d.GetBaseEpoch()
				fenced, err = rec.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: d.GetBaseEpoch()})
				if fenced {
					writing = ""
					reached["decided"]++
					if targeted {
						reached["target cut off"]++
					}
				}
			}
			trace = append(trace, fmt.Sprintf("%s: %v", what, eristatus.Reason(err)))
			if st != nil && st.Delegation != nil && !st.Delegation.Ended && st.Delegation.UpToEpoch == d.GetUpToEpoch() && eristatus.Reason(err) == eristatus.ReasonDelegationEnded {
				t.Fatalf("seed %d: %s is refused as ended under the active delegation\n%v", seed, what, trace)
			}
			if err != nil {
				continue // nothing is stored
			}
			next := rec.State()
			if writer != "" {
				if writing != "" && writing != writer {
					t.Fatalf("seed %d: %s and %s may write\n%v", seed, writing, writer, trace)
				}
				if h := next.Holders[writer]; h.Mode != subject.Active || h.Epoch <= next.FencedUpTo {
					writer = "" // an answer again, of a holder that was released since
				} else {
					writing, under = writer, d.GetAssignmentUid()
				}
			}
			if writing != "" && (next.Delegation == nil || next.Delegation.Ended || next.Delegation.AssignmentUID != under) {
				t.Fatalf("seed %d: %s may write under %s, and the active delegation is %+v\n%v", seed, writing, under, next.Delegation, trace)
			}
			for _, on := range []*subject.DelegationState{next.Delegation, next.Prepared} {
				if on == nil {
					continue
				}
				if on.Ended {
					over[on.UpToEpoch] = true
				} else if over[on.UpToEpoch] {
					t.Fatalf("seed %d: %s is over, and on record as %+v\n%v", seed, on.AssignmentUID, on, trace)
				}
			}
			for id, h := range next.Holders {
				if released[id] && h.Epoch > next.FencedUpTo {
					t.Fatalf("seed %d: %s holds the subject again\n%v", seed, id, trace)
				}
				if h.Epoch > next.FencedUpTo && !slices.ContainsFunc([]*subject.DelegationState{next.Delegation, next.Prepared}, func(on *subject.DelegationState) bool {
					return on != nil && !on.Ended && strings.HasPrefix(id, on.BaseAttachmentID+".")
				}) {
					t.Fatalf("seed %d: %s holds the subject under a delegation that is over\n%v", seed, id, trace)
				}
			}
			back := roundTrip(t, *next)
			st = &back
		}
	}
	for _, what := range []string{"promoted", "withdrawn", "decided", "given again", "target cut off"} {
		if reached[what] < 50 {
			t.Errorf("%s only %d times", what, reached[what])
		}
	}
}

// TestEndedUnderAPreparedDelegation: a target of a prepared delegation is over with that
// one, whether central released or fenced it, and though its epoch lies above the
// watermark. Its release needs nobody's word then, whoever asks. A target whose
// delegation goes on is not over.
func TestEndedUnderAPreparedDelegation(t *testing.T) {
	ref := &corev1alpha1.DelegationRef{AssignmentUid: "a2", CellUid: "c2"}
	target := &volumeruntimev1alpha1.UnpublishRequest{VolumeId: "vol", AttachmentId: "h.22", Epoch: 22, Delegation: ref}
	for how, end := range map[string]func(*subject.Record) error{
		"Fence": func(r *subject.Record) error {
			_, err := r.Fence(&volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 21, Reason: "HostLost"})
			return err
		},
		"release": func(r *subject.Record) error {
			_, err := r.Release(&volumeruntimev1alpha1.UnpublishRequest{VolumeId: "vol", AttachmentId: "h", Epoch: 21, EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: "a2", UpToEpoch: 30}})
			return err
		},
	} {
		r := load(t, prepared())
		if err := r.Acquire(&volumeruntimev1alpha1.PublishRequest{VolumeId: "vol", AttachmentId: "h.22", Epoch: 22, Mode: corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET, Delegation: ref}); err != nil {
			t.Fatal(err)
		}
		if r.Ended(target) {
			t.Error("over while its delegation is prepared")
		}
		if err := end(r); err != nil {
			t.Fatal(err)
		}
		if up := r.State().FencedUpTo; up >= 22 || !r.Ended(target) {
			t.Errorf("%s: not over, fenced up to %d", how, up)
		}
		if !r.Ended(&volumeruntimev1alpha1.UnpublishRequest{VolumeId: "vol", AttachmentId: "h.22", Epoch: 22}) {
			t.Errorf("%s: not over for a caller without the delegation", how)
		}
	}
}

// TestATargetThatCentralsFenceCutOff: central's Fence at the base epoch of a prepared
// delegation ends the targets under it, as its release does, though their epochs lie above
// the watermark. Nothing remembers them once the next prepared delegation has taken the
// place of that one: they may not stand in the way of its calls then.
func TestATargetThatCentralsFenceCutOff(t *testing.T) {
	for _, writer := range []bool{true, false} {
		for _, promotes := range []bool{true, false} {
			t.Run(fmt.Sprintf("writer record %v, Promote %v", writer, promotes), func(t *testing.T) {
				open := subject.LoadRecord
				if writer {
					open = subject.LoadWriterRecord
				}
				r, err := open("vol", prepared())
				if err != nil {
					t.Fatal(err)
				}
				ok := func(what string, err error) {
					t.Helper()
					if err != nil {
						t.Fatalf("%s: %v", what, err)
					}
				}
				publish := func(assignment, id string, epoch int64, mode corev1alpha1.GrantMode) {
					t.Helper()
					ref := &corev1alpha1.DelegationRef{AssignmentUid: assignment, CellUid: "c2"}
					ok("Publish "+id, r.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: id, Epoch: epoch, Mode: mode, Delegation: ref}))
					ok("AuthorizeHost "+id, r.Authorize(&volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: id, Epoch: epoch, CellUid: "c2", Delegation: ref}))
				}
				unpublish := func(assignment, id string, epoch int64) {
					t.Helper()
					_, err := r.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, Epoch: epoch, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: assignment, CellUid: "c2"}})
					ok("Unpublish "+id, err)
				}
				const target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
				publish("a2", "h.22", 22, target)
				_, err = r.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 21})
				ok("Fence", err)
				if st := r.State(); len(st.Holders) != 1 || st.Holders["g.11"].Epoch != 11 || st.TargetID != "" || st.FencedUpTo != 21 || !slices.Contains(st.ReleasedIDs, "h.22") {
					t.Errorf("after central's Fence: %+v", st)
				}

				ok("Delegate a3", r.Delegate(&corev1alpha1.Delegation{AssignmentUid: "a3", CellUid: "c2", BaseEpoch: 31, UpToEpoch: 40, BaseAttachmentId: "i"}))
				publish("a3", "i.32", 32, activeMode)
				ok("Delegate a4", r.Delegate(&corev1alpha1.Delegation{AssignmentUid: "a4", CellUid: "c2", BaseEpoch: 41, UpToEpoch: 50, BaseAttachmentId: "j", HandoverFromAssignmentUid: "a3"}))
				if !promotes {
					unpublish("a3", "i.32", 32)
					publish("a4", "j.42", 42, activeMode)
					return
				}
				publish("a4", "j.42", 42, target)
				unpublish("a3", "i.32", 32)
				ok("Promote", r.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: "j.42", Epoch: 42, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: "a4", CellUid: "c2"}}))
			})
		}
	}
}

// TestANewRangeOfAnAssignmentWhosePreparedOneEnded: a disk that was removed while its
// Machine moved live, and added again, has a second range of the same assignment, active
// at once. Its cell's calls are judged by that one. What the cell released under it stays
// out for good, also once another prepared delegation has taken the place of the ended one.
func TestANewRangeOfAnAssignmentWhosePreparedOneEnded(t *testing.T) {
	give := func(r *subject.Record, assignment, cell, grant, from string, base int64) {
		t.Helper()
		if err := r.Delegate(&corev1alpha1.Delegation{AssignmentUid: assignment, CellUid: cell, BaseAttachmentId: grant, BaseEpoch: base, UpToEpoch: base + 9,
			HandoverFromAssignmentUid: from}); err != nil {
			t.Fatalf("Delegate %s from %d: %v", assignment, base, err)
		}
	}
	end := func(r *subject.Record, assignment, grant string, base int64) {
		t.Helper()
		if _, err := r.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: grant, Epoch: base,
			EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: assignment, UpToEpoch: base + 9}}); err != nil {
			t.Fatalf("releasing %s: %v", grant, err)
		}
	}
	ref := &corev1alpha1.DelegationRef{AssignmentUid: "a2", CellUid: "c2"}
	publish := func(r *subject.Record, epoch int64) error {
		return r.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: fmt.Sprint("g3.", epoch), Epoch: epoch, Mode: activeMode, Delegation: ref})
	}
	again := func() *subject.Record {
		r := load(t, nil)
		give(r, "a1", "c1", "g1", "", 11)
		give(r, "a2", "c2", "g2", "a1", 21)
		end(r, "a2", "g2", 21)
		end(r, "a1", "g1", 11)
		give(r, "a2", "c2", "g3", "", 41)
		return r
	}

	t.Run("its cell holds and fences", func(t *testing.T) {
		r := again()
		if err := publish(r, 42); err != nil {
			t.Errorf("Publish: %v", err)
		}
		if err := r.Authorize(&volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: "g3.42", Epoch: 42, CellUid: "c2", Delegation: ref}); err != nil {
			t.Errorf("AuthorizeHost: %v", err)
		}
		if above, err := r.Unfence(&volumeruntimev1alpha1.UnfenceRequest{Delegation: ref}); err != nil || above != 41 {
			t.Errorf("Unfence above %d, %v", above, err)
		}
		if fenced, err := r.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 42, Delegation: ref}); err != nil || !fenced {
			t.Errorf("Fence: %v, %v", fenced, err)
		}
	})
	t.Run("the ended range stays over", func(t *testing.T) {
		r := again()
		late := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g2.22", Epoch: 22, Delegation: ref}
		if _, err := r.Release(late); err != nil || !r.Ended(late) {
			t.Errorf("a late Unpublish: %v, over: %v", err, r.Ended(late))
		}
		if err := r.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: "g2.22", Epoch: 22, Mode: activeMode, Delegation: ref}); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
			t.Errorf("a late Publish: %v", err)
		}
		end(r, "a2", "g2", 21) // central's late release
		if err := publish(r, 42); err != nil {
			t.Errorf("Publish after the late release of the ended range: %v", err)
		}
	})
	t.Run("what was released stays out", func(t *testing.T) {
		r := again()
		if _, err := r.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g3.42", Epoch: 42, Delegation: ref}); err != nil &&
			eristatus.Reason(err) != eristatus.ReasonDelegationEnded { // which the cell takes as done
			t.Fatal(err)
		}
		give(r, "a3", "c3", "g4", "a2", 51)
		if err := publish(r, 42); err == nil {
			t.Error("the Publish that the release overtook is OK")
		}
	})
}
