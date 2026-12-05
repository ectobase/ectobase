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

func fence(subj string, upTo int64) step {
	return step{
		desc: fmt.Sprintf("Fence(%s,%d)", subj, upTo),
		op:   func(tr *subject.Tracker) error { tr.Fence(subj, upTo); return nil },
		want: ok,
	}
}

func unfence(subj string) step {
	return step{
		desc: fmt.Sprintf("Unfence(%s)", subj),
		op:   func(tr *subject.Tracker) error { tr.Unfence(subj); return nil },
		want: ok,
	}
}

func TestTracker(t *testing.T) {
	tests := []struct {
		name  string
		steps []step
	}{
		{
			"1: Acquire(a,1,Active)",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
			},
		},
		{
			"2: Acquire(a,1,Active) x2 is idempotent",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "a", 1, subject.Active, ok),
			},
		},
		{
			"3: same id, different epoch is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "a", 2, subject.Active, reason(eristatus.ReasonConflict)),
			},
		},
		{
			"4: same id, different mode is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "a", 1, subject.MigrationTarget, reason(eristatus.ReasonConflict)),
			},
		},
		{
			"5: a new id below the active epoch is stale",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonStaleEpoch)),
			},
		},
		{
			"6: a second holder at the active epoch is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonConflict)),
			},
		},
		{
			"7: a superseded holder's Use goes stale",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "b", 2, subject.Active, ok),
				use("s", "a", 1, reason(eristatus.ReasonStaleEpoch)),
			},
		},
		{
			"8: a superseded holder can't re-acquire",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "b", 2, subject.Active, ok),
				acquire("s", "a", 1, subject.Active, reason(eristatus.ReasonStaleEpoch)),
			},
		},
		{
			"9: a migration target needs an active holder",
			[]step{
				acquire("s", "t", 2, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
			},
		},
		{
			"10: a migration target can't be at or below the active epoch (equal)",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
			},
		},
		{
			"11: staleness (rule 2) comes before the target rule",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				acquire("s", "t", 1, subject.MigrationTarget, reason(eristatus.ReasonStaleEpoch)),
			},
		},
		{
			"12: dual-hold: both active and target can be used",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				use("s", "a", 1, ok),
				use("s", "t", 2, ok),
			},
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
		},
		{
			"17: promoting a nonexistent target is a mode conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				promote("s", 2, reason(eristatus.ReasonModeConflict)),
			},
		},
		{
			"18: releasing an unknown id and subject never fails",
			[]step{
				release("s", "x"),
			},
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
		},
		{
			"20: releasing the active holder frees the active epoch",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				release("s", "a"),
				acquire("s", "b", 1, subject.Active, ok),
			},
		},
		{
			"21: the epoch number is retained after release",
			[]step{
				acquire("s", "a", 2, subject.Active, ok),
				release("s", "a"),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonStaleEpoch)),
			},
		},
		{
			"22: a fenced epoch can't be used",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				use("s", "a", 1, reason(eristatus.ReasonFenced)),
			},
		},
		{
			"23: fencing the same watermark again is idempotent",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				use("s", "a", 1, reason(eristatus.ReasonFenced)),
				fence("s", 1),
			},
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
		},
		{
			"25: a fenced epoch can't be re-acquired either",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				fence("s", 1),
				acquire("s", "b", 1, subject.Active, reason(eristatus.ReasonFenced)),
			},
		},
		{
			"26: the fence watermark never lowers",
			[]step{
				fence("s", 3),
				fence("s", 1),
				acquire("s", "a", 2, subject.Active, reason(eristatus.ReasonFenced)),
			},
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
		},
		{
			"28: Use of an unknown holder is NotFound, no ERI reason",
			[]step{
				use("s", "nope", 1, code(codes.NotFound)),
			},
		},
		{
			"29: Use at the wrong epoch for that holder is a conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				use("s", "a", 2, reason(eristatus.ReasonConflict)),
			},
		},
		{
			"30: epoch 0 is invalid; epochs start at 1",
			[]step{
				acquire("s", "a", 0, subject.Active, code(codes.InvalidArgument)),
			},
		},
		{
			"31: a migration target on an otherwise unknown subject is a mode conflict",
			[]step{
				acquire("s", "a", 1, subject.MigrationTarget, reason(eristatus.ReasonModeConflict)),
			},
		},
		{
			"32: a fenced target can't be promoted",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				fence("s", 2),
				promote("s", 2, reason(eristatus.ReasonFenced)),
			},
		},
		{
			"33: promoting after the target released is a mode conflict",
			[]step{
				acquire("s", "a", 1, subject.Active, ok),
				acquire("s", "t", 2, subject.MigrationTarget, ok),
				release("s", "t"),
				promote("s", 2, reason(eristatus.ReasonModeConflict)),
			},
		},
		{
			"34: subjects are independent",
			[]step{
				acquire("s1", "a", 2, subject.Active, ok),
				acquire("s2", "b", 1, subject.Active, ok),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &subject.Tracker{}
			for i, st := range tt.steps {
				err := st.op(tr)
				checkExpect(t, err, st.want, fmt.Sprintf("step %d: %s", i+1, st.desc))
			}
		})
	}
}

// TestTrackerConcurrent exercises many subjects and holders at once under -race:
// 50 goroutines each acquire a distinct holder on a distinct subject, then
// repeatedly Use it.
func TestTrackerConcurrent(t *testing.T) {
	tr := &subject.Tracker{}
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
