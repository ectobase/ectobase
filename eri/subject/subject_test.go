// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"fmt"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/subject"
)

// expect describes what a step's error must look like.
//
//   - the zero value means the step must succeed (err == nil)
//   - reason set means err must carry that ERI reason
//   - code set (with reason left empty) means err must have that gRPC code
//     and carry no ERI reason at all
type expect struct {
	code   codes.Code
	reason string
}

var ok = expect{}

func reason(r string) expect { return expect{reason: r} }

func code(c codes.Code) expect { return expect{code: c} }

func checkExpect(t *testing.T, err error, want expect, label string) {
	t.Helper()
	switch {
	case want.reason != "":
		if err == nil {
			t.Fatalf("%s: expected ERI reason %s, got nil error", label, want.reason)
		}
		if got := eristatus.Reason(err); got != want.reason {
			t.Fatalf("%s: ERI reason = %q, want %q (err: %v)", label, got, want.reason, err)
		}
	case want.code != codes.OK:
		if err == nil {
			t.Fatalf("%s: expected gRPC code %v, got nil error", label, want.code)
		}
		if got := status.Code(err); got != want.code {
			t.Fatalf("%s: code = %v, want %v (err: %v)", label, got, want.code, err)
		}
		if got := eristatus.Reason(err); got != "" {
			t.Fatalf("%s: expected no ERI reason, got %q", label, got)
		}
	default:
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", label, err)
		}
	}
}

// step is one operation applied to a shared Tracker, plus the error it must produce.
type step struct {
	desc string
	op   func(tr *subject.Tracker) error
	want expect
}

func acquire(subj, id string, epoch int64, mode subject.Mode, want expect) step {
	return step{
		desc: fmt.Sprintf("Acquire(%s,%s,%d,%v)", subj, id, epoch, mode),
		op:   func(tr *subject.Tracker) error { return tr.Acquire(subj, id, epoch, mode) },
		want: want,
	}
}

func use(subj, id string, epoch int64, want expect) step {
	return step{
		desc: fmt.Sprintf("Use(%s,%s,%d)", subj, id, epoch),
		op:   func(tr *subject.Tracker) error { return tr.Use(subj, id, epoch) },
		want: want,
	}
}

func promote(subj string, epoch int64, want expect) step {
	return step{
		desc: fmt.Sprintf("Promote(%s,%d)", subj, epoch),
		op:   func(tr *subject.Tracker) error { return tr.Promote(subj, epoch) },
		want: want,
	}
}

func release(subj, id string) step {
	return step{
		desc: fmt.Sprintf("Release(%s,%s)", subj, id),
		op:   func(tr *subject.Tracker) error { tr.Release(subj, id); return nil },
		want: ok,
	}
}

func fence(subj string, upTo int64) step { return fenceWant(subj, upTo, ok) }

func fenceWant(subj string, upTo int64, want expect) step {
	return step{
		desc: fmt.Sprintf("Fence(%s,%d)", subj, upTo),
		op:   func(tr *subject.Tracker) error { return tr.Fence(subj, upTo) },
		want: want,
	}
}

// subjects checks how many subjects the tracker keeps state for.
func subjects(n int) step {
	return step{
		desc: fmt.Sprintf("Subjects()==%d", n),
		op: func(tr *subject.Tracker) error {
			if got := subject.Subjects(tr); got != n {
				return fmt.Errorf("tracker keeps state for %d subjects, want %d", got, n)
			}
			return nil
		},
		want: ok,
	}
}

var (
	bothTiers   = []subject.Tier{subject.NodeTier, subject.BackendTier}
	nodeTier    = []subject.Tier{subject.NodeTier}
	backendTier = []subject.Tier{subject.BackendTier}
)

func unfence(subj string) step {
	return step{
		desc: fmt.Sprintf("Unfence(%s)", subj),
		op:   func(tr *subject.Tracker) error { tr.Unfence(subj); return nil },
		want: ok,
	}
}

func TestTracker(t *testing.T) {
	// Rows run under every tier in tiers; nil means both tiers, because the
	// rule they check is the same on either side of the node/backend split.
	tests := []struct {
		name  string
		steps []step
		tiers []subject.Tier
	}{
		{
			"1: Acquire(a,1,Active)",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
			},
			nil,
		},
		{
			"2: Acquire(a,1,Active) x2 is idempotent",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "a", 1, subject.Active, ok),
			},
			nil,
		},
		{
			"3: same id, different epoch is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "a", 2, subject.Active, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"4: same id, different mode is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "a", 1, subject.MigrationTarget, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"5: a new id below the active epoch is stale",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonStaleEpoch)),
			},
			nil,
		},
		{
			"6: a second holder at the active epoch is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"7: a superseded holder's Use goes stale",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "b", 2, subject.Active, ok),
				use("s", "a", 1, reason(eristatus.ReasonStaleEpoch)),
			},
			nil,
		},
		{
			"8: a superseded holder can't re-acquire",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "b", 2, subject.Active, ok),
				acquire("s", "a", 1, subject.Active, reason(eristatus.ReasonStaleEpoch)),
			},
			nil,
		},
		{
			// §7.3: rule 6 now holds on the backend tier only; see row 9n.
			"9: a migration target needs an active holder (backend tier)",
			[]step{
				acquire("s", "t", 2, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
			},
			backendTier,
		},
		{
			// §7.3: a node only sees its own holders, so a target with no local
			// holder at or above its epoch is admitted (the cross-host target).
			"9n: a migration target with no local holder is admitted (node tier)",
			[]step{
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "t", 2, ok),
			},
			nodeTier,
		},
		{
			// Rows 10 and 11 run on both tiers. On the node tier they are the
			// §7.3 rule "rejected if a local holder sits at or above its epoch":
			// MODE_CONFLICT at the local holder's epoch, STALE_EPOCH below it.
			"10: a migration target can't be at or below the active epoch (equal)",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
			},
			nil,
		},
		{
			"11: staleness (rule 2) comes before the target rule",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				acquire("s", "t", 1, subject.MigrationTarget, reason(eristatus.ReasonStaleEpoch)),
			},
			nil,
		},
		{
			"12: dual-hold: both active and target can be used",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "a", 1, ok),
				use("s", "t", 2, ok),
			},
			nil,
		},
		{
			"13: a second target is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "a", 1, ok),
				use("s", "t", 2, ok),
				acquire("s", "u", 3, subject.MigrationTarget, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"14: an active holder at the pending target's epoch is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "a", 1, ok),
				use("s", "t", 2, ok),
				acquire("s", "b", 2, subject.Active, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"15: promoting the target makes the old active epoch stale",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "a", 1, ok),
				use("s", "t", 2, ok),
				promote("s", 2, ok),
				use("s", "a", 1, reason(eristatus.ReasonStaleEpoch)),
				use("s", "t", 2, ok),
			},
			nil,
		},
		{
			"16: promoting the same epoch again is idempotent",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "a", 1, ok),
				use("s", "t", 2, ok),
				promote("s", 2, ok),
				use("s", "a", 1, reason(eristatus.ReasonStaleEpoch)),
				use("s", "t", 2, ok),
				promote("s", 2, ok),
			},
			nil,
		},
		{
			"17: promoting a nonexistent target is a mode conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				promote("s", 2, reason(eristatus.ReasonModeConflict)),
			},
			nil,
		},
		{
			"18: releasing an unknown id and subject never fails",
			[]step{
				release("s", "x"),
			},
			nil,
		},
		{
			"19: releasing a superseded holder is a no-op cleanup",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "a", 1, ok),
				use("s", "t", 2, ok),
				promote("s", 2, ok),
				use("s", "a", 1, reason(eristatus.ReasonStaleEpoch)),
				use("s", "t", 2, ok),
				release("s", "a"),
			},
			nil,
		},
		{
			"20: releasing the active holder frees the active epoch",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				release("s", "a"),
				acquire("s", "b", 1, subject.Active, ok),
			},
			nil,
		},
		{
			"21: the epoch number is retained after release",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				release("s", "a"),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonStaleEpoch)),
			},
			nil,
		},
		{
			"22: a fenced epoch can't be used",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				use("s", "a", 1, reason(eristatus.ReasonFenced)),
			},
			nil,
		},
		{
			"23: fencing the same watermark again is idempotent",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				use("s", "a", 1, reason(eristatus.ReasonFenced)),
				fence("s", 1),
			},
			nil,
		},
		{
			"24: recovery above the fence watermark works",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				use("s", "a", 1, reason(eristatus.ReasonFenced)),
				acquire("s", "b", 2, subject.Active, ok),
				use("s", "b", 2, ok),
			},
			nil,
		},
		{
			"25: a fenced epoch can't be re-acquired either",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonFenced)),
			},
			nil,
		},
		{
			"26: the fence watermark never lowers",
			[]step{
				fence("s", 3),
				fence("s", 1),
				acquire("s", "a", 2, subject.Active, reason(eristatus.ReasonFenced)),
			},
			nil,
		},
		{
			"27: unfencing restores the active holder",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				use("s", "a", 1, reason(eristatus.ReasonFenced)),
				unfence("s"),
				use("s", "a", 1, ok),
			},
			nil,
		},
		{
			"28: Use of an unknown holder is NotFound, no ERI reason",
			[]step{
				use("s", "nope", 1, code(codes.NotFound)),
			},
			nil,
		},
		{
			"29: Use at the wrong epoch for that holder is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				use("s", "a", 2, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"30: epoch 0 is invalid; epochs start at 1",
			[]step{
				acquire("s", "a", 0, subject.Active, code(codes.InvalidArgument)),
			},
			nil,
		},
		{
			// §7.3: rule 6 now holds on the backend tier only; see row 31n.
			"31: a migration target on an otherwise unknown subject is a mode conflict (backend tier)",
			[]step{
				acquire("s", "a", 1, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
			},
			backendTier,
		},
		{
			// §7.3: on the node tier the same request is admitted.
			"31n: a migration target on an otherwise unknown subject is admitted (node tier)",
			[]step{
				acquire("s", "a", 1, subject.MigrationTarget, ok),
			},
			nodeTier,
		},
		{
			"32: a fenced target can't be promoted",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				fence("s", 2),
				promote("s", 2, reason(eristatus.ReasonFenced)),
			},
			nil,
		},
		{
			"33: promoting after the target released is a mode conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				release("s", "t"),
				promote("s", 2, reason(eristatus.ReasonModeConflict)),
			},
			nil,
		},
		{
			"34: subjects are independent",
			[]step{
				acquire("s1", "a", 2, subject.Active, ok),
				acquire("s2", "b", 1, subject.Active, ok),
			},
			nil,
		},

		// §7.3: tiers and migration targets.
		{
			"35: node tier: a migration target above a local active holder is admitted",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
			},
			nodeTier,
		},
		{
			"36: node tier: a cross-host target promotes locally and supersedes later arrivals",
			[]step{
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				promote("s", 2, ok),
				use("s", "t", 2, ok),
				acquire("s", "x", 1, subject.Active, reason(eristatus.ReasonStaleEpoch)),
			},
			nodeTier,
		},
		{
			"37: node tier: a target at the epoch of a released local holder is admitted",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				release("s", "a"),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
			},
			nodeTier,
		},
		{
			"38: backend tier: rule 6 still needs a live active holder below the target",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				release("s", "a"),
				acquire("s", "t", 3, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
			},
			backendTier,
		},
		{
			"39: a second, different target is a conflict on either tier",
			[]step{
				acquire("s", "t", 2, subject.Active, ok),
				acquire("s", "u", 3, subject.MigrationTarget, ok),
				acquire("s", "v", 4, subject.MigrationTarget, reason(eristatus.ReasonConflict)),
			},
			nil,
		},

		// §7.4: Promote and holder modes.
		{
			"40: Promote is idempotent after a new target was acquired",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				promote("s", 2, ok),
				acquire("s", "u", 3, subject.MigrationTarget, ok),
				promote("s", 2, ok),
				use("s", "u", 3, ok),
			},
			nil,
		},
		{
			"41: Promote is idempotent after the promoted holder was released",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				promote("s", 2, ok),
				release("s", "t"),
				promote("s", 2, ok),
			},
			nil,
		},
		{
			"42: Promote below the active epoch is stale",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				promote("s", 2, ok),
				promote("s", 1, reason(eristatus.ReasonStaleEpoch)),
			},
			nil,
		},
		{
			"43: Promote flips the mode: the promoted id re-acquires as ACTIVE or as its original MIGRATION_TARGET",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				promote("s", 2, ok),
				acquire("s", "t", 2, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "t", 2, ok),
			},
			nil,
		},
		{
			"44: an id that was never a target can't re-acquire as one",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				promote("s", 1, ok),
				acquire("s", "a", 1, subject.MigrationTarget, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"45: Promote of a fenced active epoch is FENCED",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				promote("s", 2, ok),
				fence("s", 2),
				promote("s", 2, reason(eristatus.ReasonFenced)),
			},
			backendTier,
		},

		// §7.5: tombstones.
		{
			"46: a released id can't be acquired again",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				release("s", "a"),
				acquire("s", "a", 1, subject.Active, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"47: a released target id can't be acquired again (rollback, then a delayed retry)",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				release("s", "t"),
				acquire("s", "t", 2, subject.MigrationTarget, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"48: a released target epoch can't be a target again",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				release("s", "t"),
				acquire("s", "u", 2, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
				use("s", "a", 1, ok),
			},
			nil,
		},
		{
			"49: after a rollback a new target at a later epoch is admitted",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				release("s", "t"),
				acquire("s", "u", 3, subject.MigrationTarget, ok),
				promote("s", 3, ok),
			},
			nil,
		},

		// §7.5: Fence arguments.
		{
			"50: Fence(0) and Fence(-1) are invalid",
			[]step{
				fenceWant("s", 0, code(codes.InvalidArgument)),
				fenceWant("s", -1, code(codes.InvalidArgument)),
				acquire("s", "a", 1, subject.Active, ok),
			},
			nil,
		},

		// §7.9: unknown subjects create no state.
		{
			"51: Use, Release and Unfence of an unknown subject create no state",
			[]step{
				use("u", "x", 1, code(codes.NotFound)),
				release("u", "x"),
				unfence("u"),
				subjects(0),
				acquire("s", "a", 1, subject.Active, ok),
				use("u2", "a", 1, code(codes.NotFound)),
				release("u2", "a"),
				subjects(1),
			},
			nil,
		},

		// §7.5/§7.9: a Release that overtakes its own Acquire.
		{
			"52: releasing a never-acquired id on a known subject tombstones it",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				release("s", "y"),
				acquire("s", "y", 2, subject.Active, reason(eristatus.ReasonConflict)),
				acquire("s", "y", 2, subject.MigrationTarget, reason(eristatus.ReasonConflict)),
				use("s", "a", 1, ok),
				acquire("s", "b", 2, subject.Active, ok),
			},
			nil,
		},
		{
			"53: a subject known only through its fence also tombstones a never-acquired id",
			[]step{
				fence("s", 1),
				release("s", "y"),
				acquire("s", "y", 2, subject.Active, reason(eristatus.ReasonConflict)),
			},
			nil,
		},
		{
			"54: residual gap: on an unknown subject the release leaves no tombstone",
			[]step{
				release("u", "y"),
				subjects(0),
				acquire("u", "y", 1, subject.Active, ok),
			},
			nil,
		},
	}

	for _, tt := range tests {
		tiers := tt.tiers
		if tiers == nil {
			tiers = bothTiers
		}
		for _, tier := range tiers {
			t.Run(tier.String()+"/"+tt.name, func(t *testing.T) {
				tr := subject.NewTracker(tier)
				for i, st := range tt.steps {
					err := st.op(tr)
					checkExpect(t, err, st.want, fmt.Sprintf("step %d: %s", i+1, st.desc))
				}
			})
		}
	}
}

// TestTrackerAcquireRace has two ids race to acquire the same subject at the
// same epoch, many times over, under -race: exactly one may win, and the
// loser must see CONFLICT. It covers both an ACTIVE race and a
// MIGRATION_TARGET race (above a live active holder) on both tiers.
func TestTrackerAcquireRace(t *testing.T) {
	const iterations = 500
	for _, tier := range bothTiers {
		for _, mode := range []subject.Mode{subject.Active, subject.MigrationTarget} {
			t.Run(fmt.Sprintf("%s/%s", tier.String(), map[subject.Mode]string{subject.Active: "active", subject.MigrationTarget: "target"}[mode]), func(t *testing.T) {
				for i := range iterations {
					tr := subject.NewTracker(tier)
					epoch := int64(1)
					if mode == subject.MigrationTarget {
						if err := tr.Acquire("s", "active", 1, subject.Active); err != nil {
							t.Fatalf("iteration %d: setup: %v", i, err)
						}
						epoch = 2
					}
					start := make(chan struct{})
					errs := make([]error, 2)
					var wg sync.WaitGroup
					for j, id := range []string{"a", "b"} {
						wg.Go(func() {
							<-start
							errs[j] = tr.Acquire("s", id, epoch, mode)
						})
					}
					close(start)
					wg.Wait()

					wins := 0
					for _, err := range errs {
						switch {
						case err == nil:
							wins++
						case eristatus.Reason(err) != eristatus.ReasonConflict:
							t.Fatalf("iteration %d: loser got %v, want CONFLICT", i, err)
						}
					}
					if wins != 1 {
						t.Fatalf("iteration %d: %d winners, want exactly 1 (errs: %v)", i, wins, errs)
					}
				}
			})
		}
	}
}

// TestTrackerConcurrent exercises many subjects and holders at once under -race:
// 50 goroutines each acquire a distinct holder on a distinct subject, then
// repeatedly Use it.
func TestTrackerConcurrent(t *testing.T) {
	tr := subject.NewTracker(subject.BackendTier)
	const n = 50

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			subj := fmt.Sprintf("subject-%d", i)
			id := fmt.Sprintf("holder-%d", i)
			if err := tr.Acquire(subj, id, 1, subject.Active); err != nil {
				t.Errorf("Acquire(%s,%s): %v", subj, id, err)
				return
			}
			for j := 0; j < 20; j++ {
				if err := tr.Use(subj, id, 1); err != nil {
					t.Errorf("Use(%s,%s): %v", subj, id, err)
				}
			}
		}(i)
	}
	wg.Wait()
}

// TestTrackerTombstone: Tombstone records a release that overtook its
// acquire also on a subject never seen, which Release leaves unrecorded
// (§7.9); a provider promising safe retry uses it.
func TestTrackerTombstone(t *testing.T) {
	tr := subject.NewTracker(subject.NodeTier)
	tr.Release("fresh", "a")
	if err := tr.Acquire("fresh", "a", 1, subject.Active); err != nil {
		t.Fatalf("Release recorded nothing on an unknown subject, as §7.9 says: %v", err)
	}
	tr.Tombstone("other", "b")
	if err := tr.Acquire("other", "b", 1, subject.Active); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("the acquire that a Tombstone overtook: %v, want CONFLICT", err)
	}
}
