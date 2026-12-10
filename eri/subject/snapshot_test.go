// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
		Version:         subject.SubjectStateVersion,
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

// TestSnapshotRestoreWithAPendingTarget round-trips a state with a live
// active holder and a pending migration target.
func TestSnapshotRestoreWithAPendingTarget(t *testing.T) {
	src := subject.NewTracker(subject.BackendTier)
	must(t, src.Acquire("vol", "a", 1, subject.Active))
	must(t, src.Acquire("vol", "b", 2, subject.MigrationTarget))
	snap, _ := src.Snapshot("vol")
	want := subject.SubjectState{
		Version:  subject.SubjectStateVersion,
		Active:   1,
		ActiveID: "a",
		Target:   2,
		TargetID: "b",
		Holders:  map[string]subject.HolderState{"a": {Epoch: 1, Mode: subject.Active}, "b": {Epoch: 2, Mode: subject.MigrationTarget}},
	}
	if !reflect.DeepEqual(snap, want) {
		t.Fatalf("Snapshot = %+v, want %+v", snap, want)
	}
	dst := subject.NewTracker(subject.BackendTier)
	must(t, dst.Restore("vol", roundTrip(t, snap)))
	checkExpect(t, dst.Acquire("vol", "c", 3, subject.MigrationTarget), reason(eristatus.ReasonConflict), "a second migration target")
	must(t, dst.Promote("vol", 2))
	checkExpect(t, dst.Use("vol", "a", 1), reason(eristatus.ReasonStaleEpoch), "the old active holder after the promotion")
}

// TestRestoreAcceptsAnUnversionedState: a state persisted before the
// version field existed is version 1.
func TestRestoreAcceptsAnUnversionedState(t *testing.T) {
	var st subject.SubjectState
	must(t, json.Unmarshal([]byte(`{"active":1,"activeID":"a","holders":{"a":{"epoch":1,"mode":"Active"}}}`), &st))
	tr := subject.NewTracker(subject.BackendTier)
	must(t, tr.Restore("vol", st))
	if got, _ := tr.Snapshot("vol"); got.Version != subject.SubjectStateVersion {
		t.Fatalf("Snapshot after restoring an unversioned state has version %d, want %d", got.Version, subject.SubjectStateVersion)
	}
}

func roundTrip(t *testing.T, st subject.SubjectState) subject.SubjectState {
	t.Helper()
	b, err := json.Marshal(st)
	must(t, err)
	var back subject.SubjectState
	must(t, json.Unmarshal(b, &back))
	return back
}

// TestSnapshotRestoreProperty drives random operation sequences on both
// tiers, round-trips the state through JSON into a fresh tracker at a random
// point, and checks that the restored tracker answers every later operation
// exactly as the original does: Snapshot and Restore lose nothing the rules
// depend on, and every reachable state passes Restore's validation.
func TestSnapshotRestoreProperty(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	ids := []string{"a", "b", "c", "d"}
	for i := range 3000 {
		tier := subject.BackendTier
		if i%2 == 1 {
			tier = subject.NodeTier
		}
		n := 1 + rng.IntN(16)
		ops := make([]op, n+10)
		for j := range ops {
			ops[j] = op{kind: rng.IntN(6), id: ids[rng.IntN(len(ids))], epoch: int64(1 + rng.IntN(6)), mode: subject.Mode(1 + rng.IntN(2))}
		}
		src := subject.NewTracker(tier)
		for _, o := range ops[:n] {
			_ = o.apply(src)
		}
		snap, known := src.Snapshot("vol")
		if !known {
			continue
		}
		dst := subject.NewTracker(tier)
		if err := dst.Restore("vol", roundTrip(t, snap)); err != nil {
			t.Fatalf("sequence %d %v: Restore of a reachable state %+v: %v", i, ops[:n], snap, err)
		}
		if again, _ := dst.Snapshot("vol"); !reflect.DeepEqual(again, snap) {
			t.Fatalf("sequence %d %v: Snapshot after Restore = %+v, want %+v", i, ops[:n], again, snap)
		}
		for k, o := range ops[n:] {
			want, got := o.apply(src), o.apply(dst)
			if outcome(want) != outcome(got) {
				t.Fatalf("sequence %d %v, then %v: the restored tracker answered %s, the original %s", i, ops[:n], ops[n:n+k+1], outcome(got), outcome(want))
			}
		}
		final, _ := src.Snapshot("vol")
		if got, _ := dst.Snapshot("vol"); !reflect.DeepEqual(got, final) {
			t.Fatalf("sequence %d %v: the restored tracker ended at %+v, the original at %+v", i, ops, got, final)
		}
	}
}

// op is one tracker call of a random sequence.
type op struct {
	kind  int
	id    string
	epoch int64
	mode  subject.Mode
}

func (o op) String() string {
	return fmt.Sprintf("%s(%s@%d %v)", [...]string{"Acquire", "Promote", "Release", "Fence", "Unfence", "Use"}[o.kind], o.id, o.epoch, o.mode)
}

func (o op) apply(tr *subject.Tracker) error {
	switch o.kind {
	case 0:
		return tr.Acquire("vol", o.id, o.epoch, o.mode)
	case 1:
		return tr.Promote("vol", o.epoch)
	case 2:
		tr.Release("vol", o.id)
	case 3:
		return tr.Fence("vol", o.epoch)
	case 4:
		tr.Unfence("vol")
	case 5:
		return tr.Use("vol", o.id, o.epoch)
	}
	return nil
}

// outcome is an error's code and ERI reason.
func outcome(err error) string {
	if err == nil {
		return "OK"
	}
	return status.Code(err).String() + "/" + eristatus.Reason(err)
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
	active, target := subject.Active, subject.MigrationTarget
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
		{"a target epoch without a target id", subject.SubjectState{Active: 1, ActiveID: "a", Target: 2, Holders: map[string]subject.HolderState{"a": {Epoch: 1, Mode: active}}}},
		{"a promoted holder still a migration target", subject.SubjectState{Active: 2, ActiveID: "b", Holders: map[string]subject.HolderState{"b": {Epoch: 2, Mode: target, Promoted: true}}}},
		{"an active id naming a migration target", subject.SubjectState{Active: 2, ActiveID: "b", Holders: map[string]subject.HolderState{"b": {Epoch: 2, Mode: target}}}},
		{"the active id is the target id", subject.SubjectState{Active: 2, ActiveID: "b", Target: 2, TargetID: "b", Holders: map[string]subject.HolderState{"b": {Epoch: 2, Mode: target}}}},
		{"an active holder above the active epoch", subject.SubjectState{Active: 1, ActiveID: "a", Holders: map[string]subject.HolderState{"a": {Epoch: 1, Mode: active}, "z": {Epoch: 3, Mode: active}}}},
		{"a target below the active epoch", subject.SubjectState{Active: 3, ActiveID: "a", Target: 2, TargetID: "b", Holders: map[string]subject.HolderState{"a": {Epoch: 3, Mode: active}, "b": {Epoch: 2, Mode: target}}}},
		{"a live holder that is tombstoned", subject.SubjectState{Active: 1, ActiveID: "a", Holders: map[string]subject.HolderState{"a": {Epoch: 1, Mode: active}}, ReleasedIDs: []string{"a"}}},
		{"a newer schema version", subject.SubjectState{Version: subject.SubjectStateVersion + 1}},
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
