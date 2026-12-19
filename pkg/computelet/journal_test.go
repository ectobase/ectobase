// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The journal keeps each attempt's calls on disk: a call issued and never
// answered reads back Uncertain once the computelet restarts (a new
// session), never as a call that did not happen; an answered one keeps its
// outcome. Forget removes a machine's attempts, and no other's.
func TestJournalSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	ref := &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 1}
	j := must(OpenJournal(dir))
	if err := j.Begin(JournalMigrate, "a1", ref, "fake://t"); err != nil {
		t.Fatal(err)
	}
	if err := j.Begin(JournalCancelMigration, "a1", ref, "fake://t"); err != nil {
		t.Fatal(err)
	}
	if err := j.End(JournalCancelMigration, "a1", JournalCompleted, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED, ""); err != nil {
		t.Fatal(err)
	}
	if rec, _, _ := j.Get("a1"); rec.Ops[JournalMigrate].State != JournalPending {
		t.Errorf("an issued Migrate reads %v in its own session, want Pending", rec.Ops[JournalMigrate].State)
	}

	restarted := must(OpenJournal(dir))
	rec, ok, err := restarted.Get("a1")
	if err != nil || !ok {
		t.Fatalf("Get after a restart: %v, %v", ok, err)
	}
	if got := rec.Ops[JournalMigrate].State; got != JournalUncertain {
		t.Errorf("the unanswered Migrate reads %v after a restart, want Uncertain", got)
	}
	if got := rec.Ops[JournalCancelMigration]; got.State != JournalCompleted || got.Phase != "MIGRATION_PHASE_CANCELLED" {
		t.Errorf("the answered CancelMigration reads %+v after a restart", got)
	}
	if rec.MachineID != "ci-web" || rec.MachineUID != "m" || rec.Epoch != 1 || rec.TargetEndpoint != "fake://t" {
		t.Errorf("record %+v lost its binding", rec)
	}

	if err := restarted.Begin(JournalMigrate, "a1", ref, "fake://other"); !errors.Is(err, ErrInvalid) {
		t.Errorf("the attempt named with another endpoint: %v, want ErrInvalid", err)
	}
	other := &machinev1alpha1.MachineRef{Id: "ci-db", MachineId: "m2", Epoch: 1}
	if err := restarted.Begin(JournalMigrate, "a2", other, "fake://t"); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Forget("ci-web"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := restarted.Get("a1"); ok {
		t.Error("a1 is kept after its machine was forgotten")
	}
	if _, ok, _ := restarted.Get("a2"); !ok {
		t.Error("another machine's attempt was forgotten")
	}
	left, _ := filepath.Glob(filepath.Join(dir, "*"))
	if len(left) != 1 || filepath.Base(left[0]) != "a2.json" {
		t.Errorf("the journal directory holds %v, want a2.json alone", left)
	}
}

// An attempt id that is no plain file name is refused, never written.
func TestJournalRefusesAPathAsAttempt(t *testing.T) {
	dir := t.TempDir()
	j := must(OpenJournal(dir))
	ref := &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 1}
	for _, attempt := range []string{"", "../x", "a/b", "a.b"} {
		if err := j.Begin(JournalMigrate, attempt, ref, "fake://t"); !errors.Is(err, ErrInvalid) {
			t.Errorf("Begin of attempt %q: %v, want ErrInvalid", attempt, err)
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("the journal wrote %v", entries)
	}
}
