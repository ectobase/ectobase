// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/subject"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRestoreRoundTrip(t *testing.T) {
	src := subject.NewTracker(subject.BackendTier)
	must(t, src.Acquire("vol", "a", 1, subject.Active))
	must(t, src.Acquire("vol", "b", 2, subject.MigrationTarget))
	must(t, src.Promote("vol", 2))
	must(t, src.Acquire("vol", "c", 3, subject.MigrationTarget))
	src.Release("vol", "c") // tombstones c and target epoch 3
	src.Release("vol", "a")
	must(t, src.Fence("vol", 1))

	snap, known := src.Snapshot("vol")
	if !known {
		t.Fatal("Snapshot reported a known subject unknown")
	}
	want := subject.SubjectState{
		Active:          2,
		ActiveID:        "b",
		FencedUpTo:      1,
		Holders:         map[string]subject.HolderState{"b": {Epoch: 2, Mode: subject.Active, Promoted: true}},
		ReleasedIDs:     []string{"a", "c"},
		ReleasedTargets: []int64{3},
	}
	if !reflect.DeepEqual(snap, want) {
		t.Fatalf("Snapshot = %+v, want %+v", snap, want)
	}

	b, err := json.Marshal(snap)
	must(t, err)
	var back subject.SubjectState
	must(t, json.Unmarshal(b, &back))
	dst := subject.NewTracker(subject.BackendTier)
	must(t, dst.Restore("vol", back))
	if again, _ := dst.Snapshot("vol"); !reflect.DeepEqual(again, want) {
		t.Fatalf("Snapshot after Restore = %+v, want %+v", again, want)
	}

	// The restored tracker enforces the same rules.
	checkExpect(t, dst.Acquire("vol", "a", 4, subject.Active), reason(eristatus.ReasonConflict), "re-acquiring the released a")
	checkExpect(t, dst.Acquire("vol", "d", 1, subject.Active), reason(eristatus.ReasonFenced), "acquiring at the fenced epoch 1")
	checkExpect(t, dst.Acquire("vol", "b", 2, subject.MigrationTarget), ok, "re-acquiring the promoted b in its original mode")
	checkExpect(t, dst.Acquire("vol", "e", 3, subject.MigrationTarget), reason(eristatus.ReasonModeConflict), "a target at the released target epoch 3")
	checkExpect(t, dst.Use("vol", "b", 2), ok, "b using the volume")
}

func TestSnapshotOfAnUnknownSubject(t *testing.T) {
	tr := subject.NewTracker(subject.NodeTier)
	if _, known := tr.Snapshot("nope"); known {
		t.Fatal("Snapshot reported an unknown subject known")
	}
	if ids := tr.SubjectIDs(); len(ids) != 0 {
		t.Fatalf("SubjectIDs = %v, want none", ids)
	}
}

func TestRestoreRejectsInvalidState(t *testing.T) {
	active := subject.Active
	cases := []struct {
		name string
		st   subject.SubjectState
	}{
		{"a holder at epoch 0", subject.SubjectState{Holders: map[string]subject.HolderState{"a": {Epoch: 0, Mode: active}}}},
		{"a holder with an unknown mode", subject.SubjectState{Holders: map[string]subject.HolderState{"a": {Epoch: 1, Mode: subject.Mode(7)}}}},
		{"an empty holder id", subject.SubjectState{Holders: map[string]subject.HolderState{"": {Epoch: 1, Mode: active}}}},
		{"an active id without its holder", subject.SubjectState{Active: 1, ActiveID: "a"}},
		{"an active id at another epoch", subject.SubjectState{Active: 2, ActiveID: "a", Holders: map[string]subject.HolderState{"a": {Epoch: 1, Mode: active}}}},
		{"a target that is not a migration target", subject.SubjectState{Active: 1, Target: 2, TargetID: "b", Holders: map[string]subject.HolderState{"b": {Epoch: 2, Mode: active}}}},
		{"a negative fence watermark", subject.SubjectState{FencedUpTo: -1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tr := subject.NewTracker(subject.BackendTier)
			if err := tr.Restore("s", c.st); err == nil {
				t.Fatal("Restore accepted an invalid state")
			}
			if ids := tr.SubjectIDs(); len(ids) != 0 {
				t.Fatalf("a rejected Restore left state: %v", ids)
			}
		})
	}
}

func TestSubjectIDsAndForget(t *testing.T) {
	tr := subject.NewTracker(subject.NodeTier)
	must(t, tr.Acquire("b", "x", 1, subject.Active))
	must(t, tr.Acquire("a", "y", 1, subject.Active))
	if ids := tr.SubjectIDs(); !slices.Equal(ids, []string{"a", "b"}) {
		t.Fatalf("SubjectIDs = %v, want [a b]", ids)
	}
	tr.Forget("a")
	tr.Forget("unknown")
	if ids := tr.SubjectIDs(); !slices.Equal(ids, []string{"b"}) {
		t.Fatalf("SubjectIDs after Forget = %v, want [b]", ids)
	}
	checkExpect(t, tr.Use("a", "y", 1), code(codes.NotFound), "using a forgotten subject")
}

func TestModeText(t *testing.T) {
	for m, s := range map[subject.Mode]string{subject.Active: "Active", subject.MigrationTarget: "MigrationTarget"} {
		b, err := m.MarshalText()
		if err != nil || string(b) != s {
			t.Fatalf("%d.MarshalText() = %q, %v, want %q", int(m), b, err, s)
		}
		var back subject.Mode
		if err := back.UnmarshalText(b); err != nil || back != m {
			t.Fatalf("UnmarshalText(%q) = %v, %v, want %v", b, back, err, m)
		}
	}
	if _, err := subject.Mode(9).MarshalText(); err == nil {
		t.Fatal("MarshalText of an unknown mode succeeded")
	}
	var m subject.Mode
	if err := m.UnmarshalText([]byte("Passive")); err == nil {
		t.Fatal("UnmarshalText of an unknown mode succeeded")
	}
	b, err := json.Marshal(subject.HolderState{Epoch: 1, Mode: subject.Active})
	must(t, err)
	if string(b) != `{"epoch":1,"mode":"Active"}` {
		t.Fatalf("HolderState JSON = %s", b)
	}
}
