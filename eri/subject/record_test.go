// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// Every request of both services is one a Record judges.
var (
	_ subject.AcquireRequest   = (*volumeruntimev1alpha1.PublishRequest)(nil)
	_ subject.AuthorizeRequest = (*volumeruntimev1alpha1.AuthorizeHostRequest)(nil)
	_ subject.GrantRequest     = (*volumeruntimev1alpha1.PromoteRequest)(nil)
	_ subject.ReleaseRequest   = (*volumeruntimev1alpha1.UnpublishRequest)(nil)
	_ subject.FenceRequest     = (*volumeruntimev1alpha1.FenceRequest)(nil)
	_ subject.UnfenceRequest   = (*volumeruntimev1alpha1.UnfenceRequest)(nil)
	_ subject.AcquireRequest   = (*networkruntimev1alpha1.CommitRequest)(nil)
	_ subject.GrantRequest     = (*networkruntimev1alpha1.PromoteRequest)(nil)
	_ subject.ReleaseRequest   = (*networkruntimev1alpha1.WithdrawRequest)(nil)
	_ subject.FenceRequest     = (*networkruntimev1alpha1.FenceRequest)(nil)
)

const activeMode = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE

var (
	ownCell   = &corev1alpha1.DelegationRef{AssignmentUid: "a1", CellUid: "c1"}
	delegated = &corev1alpha1.Delegation{AssignmentUid: "a1", CellUid: "c1", BaseEpoch: 10, UpToEpoch: 20, BaseAttachmentId: "g"}
)

func load(t *testing.T, st *subject.SubjectState) *subject.Record {
	t.Helper()
	rec, err := subject.LoadRecord("vol", st)
	must(t, err)
	return rec
}

// heldBy is the state of a subject delegated from 10 to 20 with the cell's
// holders at epochs, the last the active one.
func heldBy(epochs ...int64) *subject.SubjectState {
	st := &subject.SubjectState{Version: 2, Holders: map[string]subject.HolderState{}, Delegation: &subject.DelegationState{
		AssignmentUID: "a1", CellUID: "c1", BaseEpoch: 10, UpToEpoch: 20, BaseAttachmentID: "g",
	}}
	for _, e := range epochs {
		st.Active, st.ActiveID = e, attachment(e)
		st.Holders[st.ActiveID] = subject.HolderState{Epoch: e, Mode: subject.Active}
	}
	return st
}

func attachment(epoch int64) string { return fmt.Sprintf("g.%d", epoch) }

func publish(epoch int64) *volumeruntimev1alpha1.PublishRequest {
	return &volumeruntimev1alpha1.PublishRequest{AttachmentId: attachment(epoch), Epoch: epoch, Mode: activeMode, Delegation: ownCell}
}

func authorize(epoch int64) *volumeruntimev1alpha1.AuthorizeHostRequest {
	return &volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: attachment(epoch), Epoch: epoch, Mode: activeMode, CellUid: "c1", Delegation: ownCell}
}

// TestRecordAuthorizeBesideALowerHolder: rule 8 for AuthorizeHost. No sequence
// of a cell's calls leads to two holders, so only this test has the state.
func TestRecordAuthorizeBesideALowerHolder(t *testing.T) {
	rec := load(t, heldBy(11, 12))
	checkExpect(t, rec.Authorize(authorize(12)), reason(eristatus.ReasonInUse), "authorizing beside a lower holder")
	checkExpect(t, rec.Acquire(publish(12)), reason(eristatus.ReasonInUse), "a repeated acquire beside a lower holder")
	fenced, err := rec.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 11, Delegation: ownCell})
	must(t, err)
	if !fenced {
		t.Fatal("a Fence in the range fenced nothing")
	}
	checkExpect(t, rec.Authorize(authorize(12)), ok, "authorizing once the lower holder is fenced")
}

// TestRecordOrder: FENCED and STALE_EPOCH come before IN_USE, and a refused call
// leaves the state as it was.
func TestRecordOrder(t *testing.T) {
	st := heldBy(11, 13)
	rec := load(t, st)
	checkExpect(t, rec.Acquire(publish(12)), reason(eristatus.ReasonStaleEpoch), "acquiring between two holders")
	st.FencedUpTo = 12
	rec = load(t, st)
	checkExpect(t, rec.Acquire(publish(12)), reason(eristatus.ReasonFenced), "acquiring at the watermark")

	st = heldBy(11)
	rec = load(t, st)
	checkExpect(t, rec.Acquire(publish(12)), reason(eristatus.ReasonInUse), "acquiring beside the holder")
	if got := rec.State(); !reflect.DeepEqual(got, load(t, st).State()) {
		t.Fatalf("a refused acquire left %+v", got)
	}
}

// TestRecordAuthorizeOfAnotherCell: the host an AuthorizeHost names is one of
// the calling cell's.
func TestRecordAuthorizeOfAnotherCell(t *testing.T) {
	req := authorize(11)
	req.CellUid = "c2"
	if err := load(t, heldBy(11)).Authorize(req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("AuthorizeHost for another cell's host: %v, want InvalidArgument", err)
	}
}

// TestRecordOfNobodysCall: who names no delegation holds nothing, whatever is on
// record.
func TestRecordOfNobodysCall(t *testing.T) {
	ended := heldBy(11)
	ended.FencedUpTo, ended.Delegation.Ended = 20, true
	for what, c := range map[string]struct {
		st   *subject.SubjectState
		want string
	}{
		"without a record":    {nil, eristatus.ReasonNotDelegated},
		"after a delegation":  {ended, eristatus.ReasonNotDelegated},
		"beside a delegation": {heldBy(11), eristatus.ReasonDelegatedToAnother},
	} {
		for verb, call := range map[string]func(*subject.Record, int64) error{
			"Acquire": func(r *subject.Record, epoch int64) error {
				req := publish(epoch)
				req.Delegation = nil
				return r.Acquire(req)
			},
			"Authorize": func(r *subject.Record, epoch int64) error {
				req := authorize(epoch)
				req.Delegation = nil
				return r.Authorize(req)
			},
			"Promote": func(r *subject.Record, epoch int64) error {
				return r.Promote(&volumeruntimev1alpha1.PromoteRequest{AttachmentId: attachment(epoch), Epoch: epoch})
			},
		} {
			for _, epoch := range []int64{1, 11, 12, 21} {
				rec := load(t, c.st)
				before := rec.State()
				checkExpect(t, call(rec, epoch), reason(c.want), fmt.Sprintf("%s at %d %s", verb, epoch, what))
				if got := rec.State(); !reflect.DeepEqual(got, before) {
					t.Errorf("%s at %d %s left %+v", verb, epoch, what, got)
				}
			}
		}
	}
}

// TestRecordDelegateBesideAHolder: no call makes a holder without a delegation any
// more. A record that has one takes no delegation before it is released or fenced.
func TestRecordDelegateBesideAHolder(t *testing.T) {
	held := func(epoch int64) *subject.SubjectState {
		return &subject.SubjectState{Version: 1, Active: epoch, ActiveID: "a", Holders: map[string]subject.HolderState{"a": {Epoch: epoch, Mode: subject.Active}}}
	}
	for epoch, want := range map[int64]string{5: eristatus.ReasonInUse, 10: eristatus.ReasonStaleEpoch, 11: eristatus.ReasonStaleEpoch} {
		checkExpect(t, load(t, held(epoch)).Delegate(delegated), reason(want), fmt.Sprintf("delegating beside a holder at %d", epoch))
	}
	doubted := held(5)
	doubted.Version = 4
	h := doubted.Holders["a"]
	h.Doubt = "h1"
	doubted.Holders["a"] = h
	checkExpect(t, load(t, doubted).Delegate(delegated), reason(eristatus.ReasonInUse), "delegating beside a doubt")
	rec := load(t, held(5))
	_, err := rec.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 5})
	must(t, err)
	must(t, rec.Delegate(delegated))
}

// TestRecordReleased: Release names what the backend gives up.
func TestRecordReleased(t *testing.T) {
	unpublish := func(id string, epoch int64, ref *corev1alpha1.DelegationRef, ends *corev1alpha1.EndedDelegation) *volumeruntimev1alpha1.UnpublishRequest {
		return &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, Epoch: epoch, Delegation: ref, EndsDelegation: ends}
	}
	own := &corev1alpha1.EndedDelegation{AssignmentUid: "a1", UpToEpoch: 20}
	for what, c := range map[string]struct {
		req        *volumeruntimev1alpha1.UnpublishRequest
		want       []string
		fencedUpTo int64
	}{
		"a cell's own":           {unpublish("g.11", 11, ownCell, nil), []string{"g.11"}, 0},
		"a cell's unseen":        {unpublish("g.12", 12, ownCell, nil), []string{"g.12"}, 0},
		"a cell's below":         {unpublish("g.11", 10, ownCell, nil), nil, 0},
		"central's older":        {unpublish("old", 5, nil, nil), []string{"old"}, 0},
		"the delegation":         {unpublish("g", 10, nil, own), []string{"g", "g.11"}, 20},
		"an earlier one":         {unpublish("f", 1, nil, &corev1alpha1.EndedDelegation{AssignmentUid: "a0", UpToEpoch: 9}), nil, 0},
		"one short of its range": {unpublish("g", 10, nil, &corev1alpha1.EndedDelegation{AssignmentUid: "a1", UpToEpoch: 15}), []string{"g", "g.11"}, 20},
	} {
		rec := load(t, heldBy(11))
		got, err := rec.Release(c.req)
		must(t, err)
		if !reflect.DeepEqual(got, c.want) || rec.State().FencedUpTo != c.fencedUpTo {
			t.Errorf("%s: released %v, fenced up to %d; want %v, %d", what, got, rec.State().FencedUpTo, c.want, c.fencedUpTo)
		}
	}
	rec := load(t, heldBy(11))
	if _, err := rec.Release(unpublish("", 10, nil, own)); status.Code(err) != codes.InvalidArgument {
		t.Errorf("ending a delegation without a base attachment: %v, want InvalidArgument", err)
	}
}

// TestRecordUnfence: a cell ends the address fences of its own Fences, central
// every one.
func TestRecordUnfence(t *testing.T) {
	rec := load(t, heldBy(11))
	for _, c := range []struct {
		ref  *corev1alpha1.DelegationRef
		want int64
	}{{ownCell, 10}, {nil, 0}} {
		if above, err := rec.Unfence(&volumeruntimev1alpha1.UnfenceRequest{Delegation: c.ref}); err != nil || above != c.want {
			t.Errorf("Unfence of %v: above %d, %v; want %d", c.ref, above, err, c.want)
		}
	}
}

// TestRecordDelete: a subject goes only without a delegation and a holder.
func TestRecordDelete(t *testing.T) {
	must(t, load(t, nil).Delete())
	rec := load(t, heldBy())
	checkExpect(t, rec.Delete(), reason(eristatus.ReasonInUse), "deleting a delegated subject")
	must(t, rec.Acquire(publish(11)))
	_, err := rec.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 20})
	must(t, err)
	checkExpect(t, rec.Delete(), reason(eristatus.ReasonInUse), "deleting a subject with a fenced holder")
	_, err = rec.Release(&volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g.11", Epoch: 11})
	must(t, err)
	must(t, rec.Delete())
	if st := rec.State(); st != nil {
		t.Fatalf("a deleted subject has the record %+v", st)
	}
}

// TestRecordState: a delegation survives the round trip in state version 2, and
// is in no state a Tracker takes.
func TestRecordState(t *testing.T) {
	rec := load(t, nil)
	if st := rec.State(); st != nil {
		t.Fatalf("a new subject has the record %+v", st)
	}
	must(t, rec.Delegate(delegated))
	must(t, rec.Acquire(publish(11)))
	active := *rec.State()
	if !reflect.DeepEqual(&active, heldBy(11)) {
		t.Fatalf("State = %+v, want %+v", active, heldBy(11))
	}
	_, err := rec.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 20})
	must(t, err)
	for _, st := range []subject.SubjectState{active, *rec.State()} {
		back := roundTrip(t, st)
		if again := load(t, &back).State(); !reflect.DeepEqual(*again, st) {
			t.Errorf("State after LoadRecord = %+v, want %+v", *again, st)
		}
		if err := subject.NewTracker(subject.BackendTier).Restore("vol", st); err == nil {
			t.Errorf("a Tracker took a state with a delegation: %+v", st.Delegation)
		}
	}
	// Without one the state is that of an earlier release.
	plain := load(t, nil)
	_, err = plain.Fence(&volumeruntimev1alpha1.FenceRequest{UpToEpoch: 1})
	must(t, err)
	if st := plain.State(); st.Version != 1 {
		t.Errorf("a state without a delegation has version %d, want 1", st.Version)
	}
}

// TestRecordContext: a cell commits with the context its delegation was given
// with and no other, and the next delegation has its own.
func TestRecordContext(t *testing.T) {
	give := func(base, upTo int64, context string) *corev1alpha1.Delegation {
		return &corev1alpha1.Delegation{AssignmentUid: "a1", CellUid: "c1", BaseEpoch: base, UpToEpoch: upTo, BaseAttachmentId: "g", Context: []byte(context)}
	}
	commit := func(rec *subject.Record, epoch int64, context string) error {
		return rec.Acquire(&networkruntimev1alpha1.CommitRequest{AttachmentId: attachment(epoch), Epoch: epoch, Mode: activeMode, Context: []byte(context), Delegation: ownCell})
	}
	refused := func(err error, what string) {
		t.Helper()
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", what, err)
		}
	}
	rec := load(t, nil)
	must(t, rec.Delegate(give(10, 20, "net-a")))
	must(t, rec.Delegate(give(10, 20, "net-a")))
	checkExpect(t, rec.Delegate(give(10, 20, "net-b")), reason(eristatus.ReasonDelegatedToAnother), "delegating again with another context")

	st := roundTrip(t, *rec.State())
	rec = load(t, &st)
	refused(commit(rec, 11, "net-b"), "a Commit with another context")
	refused(commit(rec, 11, ""), "a Commit without a context")
	must(t, commit(rec, 11, "net-a"))
	refused(commit(rec, 11, "net-b"), "a repeated Commit with another context")

	_, err := rec.Fence(&networkruntimev1alpha1.FenceRequest{UpToEpoch: 20})
	must(t, err)
	must(t, rec.Delegate(give(30, 40, "")))
	refused(commit(rec, 31, "net-a"), "a Commit with the context of the delegation before")
	must(t, commit(rec, 31, ""))
}

func TestLoadRecordRejectsAnInvalidDelegation(t *testing.T) {
	for what, change := range map[string]func(*subject.SubjectState){
		"version 1":                     func(st *subject.SubjectState) { st.Version = 1 },
		"no assignment":                 func(st *subject.SubjectState) { st.Delegation.AssignmentUID = "" },
		"no cell":                       func(st *subject.SubjectState) { st.Delegation.CellUID = "" },
		"no base attachment":            func(st *subject.SubjectState) { st.Delegation.BaseAttachmentID = "" },
		"no base epoch":                 func(st *subject.SubjectState) { st.Delegation.BaseEpoch = 0 },
		"no range":                      func(st *subject.SubjectState) { st.Delegation.UpToEpoch = 10 },
		"active, but fenced to its end": func(st *subject.SubjectState) { st.FencedUpTo = 20 },
		"ended, but not fenced":         func(st *subject.SubjectState) { st.Delegation.Ended = true },
	} {
		st := heldBy(11)
		change(st)
		if _, err := subject.LoadRecord("vol", st); err == nil || !strings.Contains(err.Error(), "vol") {
			t.Errorf("%s: %v, want an error that names the subject", what, err)
		}
	}
}

func TestValidateDelegationMaxEpoch(t *testing.T) {
	d := &corev1alpha1.Delegation{AssignmentUid: "a", CellUid: "c", BaseAttachmentId: "g", BaseEpoch: 1, UpToEpoch: math.MaxUint32}
	must(t, subject.ValidateDelegation(d, math.MaxUint32))
	d.UpToEpoch++
	if err := subject.ValidateDelegation(d, math.MaxUint32); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a range above the highest epoch: %v, want InvalidArgument", err)
	}
}
