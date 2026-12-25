// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
)

// TestASourceThatEnds: the machine of a live migration's source ends, as its VMM dies
// or its host restarts. Its recovery is asked for, whatever became of the attempt, unless
// the guest is known to have left. Only what the runtime itself answers says that the
// guest never left.
func TestASourceThatEnds(t *testing.T) {
	const (
		stayed  = "the guest never left"
		unknown = "nobody can say"
		left    = "it left"
		// The attempt is over, and a VM that is to be off needs no recovery.
		stayedOff = "the guest never left, and is off"
	)
	begun := func(outcome fake.MigrationOutcome) func(*testing.T, *harness) {
		return func(t *testing.T, h *harness) {
			h.running(t)
			h.migrate(t, testEndpoint, outcome)
		}
	}
	stops := func(t *testing.T, h *harness) {
		h.machines.CancelDelay = time.Hour
		begun(fake.MigrationNeverFinishes)(t, h)
	}
	withdrawn := func(i *runtimev1alpha1.MachineInstance) { i.Spec.Migration.Withdrawn = true }
	keep := func(*runtimev1alpha1.MachineInstance) {}
	off := func(i *runtimev1alpha1.MachineInstance) { i.Spec.Power = runtimev1alpha1.PowerOff }
	for _, tc := range []struct {
		name  string
		inst  func(*runtimev1alpha1.MachineInstance)
		start func(*testing.T, *harness) // what the runtime has of it, nil for nothing
		// what is said of the guest while the generation goes on, "" for not tested,
		// and once it is over
		living, over string
	}{
		{"before the attempt began", keep, func(t *testing.T, h *harness) { h.running(t) }, stayed, stayed},
		{"after the attempt failed", keep, begun(fake.MigrationFails), stayed, stayed},
		{"after the attempt failed in the transfer", keep, begun(fake.MigrationFailsAfterTransfer), unknown, unknown},
		{"while the guest is sent", keep, begun(fake.MigrationNeverFinishes), unknown, stayed}, // it is cancelled
		{"while the guest is sent, and that does not stop", keep, stops, unknown, unknown},
		{"while the guest is sent, and the order is taken back", withdrawn, begun(fake.MigrationNeverFinishes), stayed, stayed},
		{"while the guest is sent, the order is taken back, and that does not stop", withdrawn, stops, unknown, unknown},
		{"after the guest left", keep, begun(fake.MigrationSucceeds), left, left},
		{"before the attempt began, and the runtime cannot migrate", keep, func(t *testing.T, h *harness) {
			h.running(t)
			h.r.eps.setRuntime(nil)
		}, unknown, unknown},
		{"while the guest is sent, and is to be off", off, stops, unknown, unknown},
		{"after the attempt failed, and is to be off", off, begun(fake.MigrationFails), stayedOff, stayedOff},
		{"and the runtime forgot it, and it is to be off", off, nil, "", unknown},
		{"and the runtime forgot it", keep, nil, "", unknown},
		{"and the runtime forgot it, and the order is taken back", withdrawn, nil, "", unknown},
	} {
		for generation, want := range map[string]string{"living": tc.living, "over": tc.over} {
			if want == "" {
				continue
			}
			t.Run(tc.name+"/"+generation, func(t *testing.T) {
				h := newHarness(t, boundInstance(migratingTo(testEndpoint), tc.inst), boundGrant(withFinalizer))
				if tc.start != nil {
					tc.start(t, h)
					if !h.machines.SetTerminated("ci-web", true) {
						t.Fatal("the runtime has no such machine")
					}
				}
				now := time.Now()
				h.r.terminatedGrace = 30 * time.Second
				h.r.now = func() time.Time { return now }
				asked := func() string {
					c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested)
					switch {
					case c == nil:
						return left
					case *c.Reason != runtimev1alpha1.ReasonTerminated:
						t.Fatalf("RecoveryRequested %s: %s", *c.Reason, *c.Message)
					case strings.Contains(*c.Message, unansweredMessage):
						return unknown
					}
					return stayed
				}
				if generation == "over" {
					h.r.eps.setGeneration(testGeneration, true)
				} else {
					_, _ = h.reconcile(t) // it may fail for the attempt alone
					if got := asked(); got != left {
						t.Fatalf("its recovery is asked for at once (%s): a late answer has the grace period", got)
					}
					now = now.Add(time.Minute)
				}
				_, _ = h.reconcile(t)
				if got := asked(); got != want && (got != left || want != stayedOff) {
					t.Fatalf("the host says %q, want %q", got, want)
				}
				// What the instance reports of the attempt is what the cell and central go by.
				r, ok := h.migrationReport()
				never := ok && r != nil && NeverHandedOver(&runtimev1alpha1.InstanceMigrationStatus{Phase: *r.Phase, Durable: r.Durable != nil && *r.Durable, TransferStarted: r.TransferStarted != nil && *r.TransferStarted})
				if never != (want == stayed || want == stayedOff) {
					t.Fatalf("the attempt's report %+v, and the host says %q", r, want)
				}
				if generation == "over" {
					h.expectEmpty(t)
				}
			})
		}
	}
}

// TestARuntimeThatKnowsNoMigrationHasNoAnswer: the host restarted with a runtime that has
// no live migration, or refuses it, or has not been asked yet what it can do.
func TestARuntimeThatKnowsNoMigrationHasNoAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		inst    func(*runtimev1alpha1.MachineInstance)
		unknown bool // no check of the runtime passed yet
		asks    bool
	}{
		"it has no such call":            {err: status.Error(codes.Unimplemented, "unknown method"), asks: true},
		"it does not support it":         {err: eristatus.Unsupported("no live migration"), asks: true},
		"the same for a withdrawn order": {err: status.Error(codes.Unimplemented, "unknown method"), inst: func(i *runtimev1alpha1.MachineInstance) { i.Spec.Migration.Withdrawn = true }, asks: true},
		"it is away":                     {err: status.Error(codes.Unavailable, "down")},
		"it was not asked yet":           {unknown: true},
	} {
		t.Run(name, func(t *testing.T) {
			inst := func(*runtimev1alpha1.MachineInstance) {}
			if tc.inst != nil {
				inst = tc.inst
			}
			h := newHarness(t, boundInstance(migratingTo(testEndpoint), inst), boundGrant(withFinalizer))
			h.r.eps.setGeneration(testGeneration, true)
			if tc.unknown {
				h.r.eps.liveKnown = false
			} else {
				h.calls.failWith(cancelMethod, tc.err)
			}
			_, err := h.reconcile(t)
			if asks := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested) != nil; asks != tc.asks || (err == nil) != tc.asks {
				t.Fatalf("its recovery is asked for: %t, %v; want %t", asks, err, tc.asks)
			}
		})
	}
}

// TestAnOutageOfTheRuntimeIsNoAnswer: whether the guest left is asked again, and the
// machine stays, until the runtime answers.
func TestAnOutageOfTheRuntimeIsNoAnswer(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant(withFinalizer))
	h.running(t)
	h.migrate(t, testEndpoint, fake.MigrationNeverFinishes)
	h.r.eps.setGeneration(testGeneration, true)
	h.machines.DropAnswers("CancelMigration", 1)
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("the pass succeeded without an answer")
	}
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c != nil {
		t.Fatalf("its recovery is asked for: %s", *c.Message)
	}
	h.reconcileOK(t)
	if r, ok := h.migrationReport(); !ok || r.Phase == nil || *r.Phase != runtimev1alpha1.InstanceMigrationCancelled {
		t.Fatalf("the migration's report %+v", r)
	}
	h.expectEmpty(t)
}
