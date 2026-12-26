// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// openVerified opens dir's journal for a new session and verifies it
// against annotation, failing t unless it is usable.
func openVerified(t *testing.T, dir, annotation string) *Journal {
	t.Helper()
	j := OpenJournal(dir)
	if err := j.Verify(annotation); err != nil {
		t.Fatalf("verify: %v", err)
	}
	return j
}

// initDir initialises a journal in a new directory, as `journal init` does.
func initDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if _, err := InitJournal(dir, "", "installer", "boot-1"); err != nil {
		t.Fatal(err)
	}
	return dir
}

func machineKey(id string, epoch int64) JournalKey {
	return JournalKey{Machine: id, MachineUID: "m-" + id, Epoch: epoch}
}

func nicKey(id string) JournalKey {
	return JournalKey{Kind: AttachmentNetwork, Attachment: "g-" + id, Machine: id, MachineUID: "m-" + id, Epoch: 1, Name: "eth0", Plugin: "evpn"}
}

// TestJournalStates is one row per row of the session-start table (design
// §4.19, "States on session start").
func TestJournalStates(t *testing.T) {
	established := func(t *testing.T) (string, string) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		return dir, j.Annotation()
	}
	t.Run("valid and matching: reconcile", func(t *testing.T) {
		dir, ann := established(t)
		if err := OpenJournal(dir).Verify(ann); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("valid without an annotation after journal init: reconcile, and the annotation is written", func(t *testing.T) {
		// The first session created the journal and crashed before its
		// Lease named it.
		dir, ann := established(t)
		j := OpenJournal(dir)
		if err := j.Verify(""); err != nil {
			t.Fatal(err)
		}
		if a := j.Annotation(); a != ann || !strings.HasSuffix(a, "/1") {
			t.Fatalf("annotation %q, want %s", a, ann)
		}
	})
	t.Run("a mismatching journalID: JournalMismatch", func(t *testing.T) {
		dir, _ := established(t)
		err := OpenJournal(dir).Verify("3b7e0000-0000-4000-8000-000000000000/1")
		wantReason(t, err, ReasonJournalMismatch)
	})
	t.Run("absent with an init marker and no annotation: an empty journal", func(t *testing.T) {
		dir := initDir(t)
		j := OpenJournal(dir)
		if err := j.Verify(""); err != nil {
			t.Fatal(err)
		}
		if len(j.Entries()) != 0 {
			t.Fatal("a new journal is empty")
		}
		if _, err := os.Stat(filepath.Join(dir, journalInitMarker)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("the init marker is consumed")
		}
		if aud := j.Audits(); len(aud) != 1 || aud[0].Kind != AuditInit || aud[0].Operator != "installer" {
			t.Fatalf("the first record audits the initialisation: %+v", aud)
		}
	})
	t.Run("absent without an init marker: JournalMissing", func(t *testing.T) {
		wantReason(t, OpenJournal(t.TempDir()).Verify(""), ReasonJournalMissing)
	})
	t.Run("empty without an init marker: JournalMissing", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, journalFile), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		wantReason(t, OpenJournal(dir).Verify(""), ReasonJournalMissing)
	})
	t.Run("absent with the annotation present: JournalMissing", func(t *testing.T) {
		dir := initDir(t)
		wantReason(t, OpenJournal(dir).Verify("3b7e0000-0000-4000-8000-000000000000/4"), ReasonJournalMissing)
	})
	t.Run("corrupt: JournalUnreadable", func(t *testing.T) {
		dir, ann := established(t)
		f, err := os.OpenFile(filepath.Join(dir, journalFile), os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.WriteString("00000000 {\"entry\":{}}\n")
		_ = f.Close()
		wantReason(t, OpenJournal(dir).Verify(ann), ReasonJournalUnreadable)
	})
	t.Run("unreadable: JournalUnreadable", func(t *testing.T) {
		dir, ann := established(t)
		if err := os.Chmod(filepath.Join(dir, journalFile), 0); err != nil {
			t.Fatal(err)
		}
		if os.Geteuid() == 0 {
			t.Skip("root reads every file")
		}
		wantReason(t, OpenJournal(dir).Verify(ann), ReasonJournalUnreadable)
	})
	t.Run("a generation below the annotation's: JournalUnreadable", func(t *testing.T) {
		dir, ann := established(t)
		id, _, _ := strings.Cut(ann, "/")
		wantReason(t, OpenJournal(dir).Verify(id+"/7"), ReasonJournalUnreadable)
	})
	t.Run("a torn last line (a crash during an append) is no record", func(t *testing.T) {
		dir, ann := established(t)
		f, err := os.OpenFile(filepath.Join(dir, journalFile), os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.WriteString("1234abcd {\"entry\":{\"id\":9")
		_ = f.Close()
		j := OpenJournal(dir)
		if err := j.Verify(ann); err != nil {
			t.Fatal(err)
		}
		// The torn tail is truncated before the next append: the record
		// does not continue the torn line, and the journal reads back.
		if _, err := j.Begin(JournalCreateMachine, machineKey("i1", 1)); err != nil {
			t.Fatal(err)
		}
		_ = j.Close()
		k := openVerified(t, dir, ann)
		if es := k.Entries(); len(es) != 1 || es[0].Op != JournalCreateMachine {
			t.Fatalf("entries %+v", es)
		}
	})
}

// TestJournalFailedWrite: a write that fails mid-session leaves no torn
// bytes for the next record to follow: they are truncated at once, or the
// journal records nothing until it is verified again.
func TestJournalFailedWrite(t *testing.T) {
	torn := func(fails ...string) func(string, *JournalEntry) error {
		return func(step string, _ *JournalEntry) error {
			if slices.Contains(fails, step) {
				return syscall.EIO
			}
			return nil
		}
	}
	t.Run("a torn append is truncated, and the next one is a record", func(t *testing.T) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		j.fault = torn(faultAppendTorn)
		if _, err := j.Begin(JournalCreateMachine, machineKey("i1", 1)); !errors.Is(err, ErrJournalUnwritable) {
			t.Fatalf("got %v", err)
		}
		j.fault = nil
		if _, err := j.Begin(JournalCreateMachine, machineKey("i2", 1)); err != nil {
			t.Fatal(err)
		}
		k := openVerified(t, dir, j.Annotation())
		if es := k.Entries(); len(es) != 1 || es[0].Key.Machine != "i2" {
			t.Fatalf("entries %+v, want only i2's", es)
		}
	})
	t.Run("a torn append that cannot be truncated: nothing is recorded until the journal is verified again", func(t *testing.T) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		ann := j.Annotation()
		j.fault = torn(faultAppendTorn, faultTruncate)
		if _, err := j.Begin(JournalCreateMachine, machineKey("i1", 1)); !errors.Is(err, ErrJournalUnwritable) {
			t.Fatalf("got %v", err)
		}
		j.fault = nil
		if !j.Broken() {
			t.Fatal("the journal is broken")
		}
		if _, err := j.Begin(JournalCreateMachine, machineKey("i2", 1)); !errors.Is(err, ErrJournalUnwritable) {
			t.Fatalf("an intent after the failed write: %v, want ErrJournalUnwritable", err)
		}
		wantReason(t, j.Err(), ReasonJournalUnwritable)
		if a := j.Annotation(); a != "" {
			t.Fatalf("a broken journal names %q on the Lease", a)
		}
		// Verified again (by this session or the next), the torn tail is
		// truncated and records follow.
		if err := j.Verify(ann); err != nil {
			t.Fatal(err)
		}
		if _, err := j.Begin(JournalCreateMachine, machineKey("i3", 1)); err != nil {
			t.Fatal(err)
		}
		k := openVerified(t, dir, ann)
		if es := k.Entries(); len(es) != 1 || es[0].Key.Machine != "i3" {
			t.Fatalf("entries %+v, want only i3's", es)
		}
	})
	t.Run("a compaction that fails after its rename: nothing is appended to the replaced file", func(t *testing.T) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		ann := j.Annotation()
		j.fault = torn(faultCompactRenamed)
		if err := j.Compact(nil); err == nil {
			t.Fatal("the compaction fails")
		}
		j.fault = nil
		if _, err := j.Begin(JournalCreateMachine, machineKey("i1", 1)); !errors.Is(err, ErrJournalUnwritable) {
			t.Fatalf("an intent after the failed compaction: %v, want ErrJournalUnwritable", err)
		}
		if err := j.Verify(ann); err != nil {
			t.Fatal(err)
		}
		if _, err := j.Begin(JournalCreateMachine, machineKey("i2", 1)); err != nil {
			t.Fatal(err)
		}
		k := openVerified(t, dir, j.Annotation())
		if es := k.Entries(); len(es) != 1 || es[0].Key.Machine != "i2" {
			t.Fatalf("entries %+v, want i2's in the compacted journal", es)
		}
	})
}

func wantReason(t *testing.T, err error, reason string) {
	t.Helper()
	if JournalReason(err) != reason {
		t.Fatalf("got %v (reason %q), want %s", err, JournalReason(err), reason)
	}
}

// TestJournalDurableIntent: the intent is on disk before Begin returns, a
// write failure refuses it, and a crash leaves it Uncertain.
func TestJournalDurableIntent(t *testing.T) {
	t.Run("the intent is on disk when Begin returns", func(t *testing.T) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		if _, err := j.Begin(JournalCreateMachine, machineKey("i1", 1)); err != nil {
			t.Fatal(err)
		}
		// A second process reads it back.
		k := openVerified(t, dir, j.Annotation())
		if es := k.Entries(); len(es) != 1 || es[0].Op != JournalCreateMachine {
			t.Fatalf("entries %+v", es)
		}
	})
	t.Run("a full filesystem refuses the intent", func(t *testing.T) {
		j := openVerified(t, initDir(t), "")
		j.fault = func(step string, _ *JournalEntry) error {
			if step == faultAppend {
				return syscall.ENOSPC
			}
			return nil
		}
		_, err := j.Begin(JournalCreateMachine, machineKey("i1", 1))
		if !errors.Is(err, ErrJournalUnwritable) || !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("got %v", err)
		}
		if len(j.Entries()) != 0 {
			t.Fatal("a refused intent is not recorded")
		}
	})
	t.Run("a crash after the intent reads back Uncertain", func(t *testing.T) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		if _, err := j.Begin(JournalCreateMachine, machineKey("i1", 1)); err != nil {
			t.Fatal(err)
		}
		k := openVerified(t, dir, j.Annotation())
		if es := k.Unresolved(); len(es) != 1 || es[0].State != JournalUncertain {
			t.Fatalf("unresolved %+v", es)
		}
	})
	t.Run("a crash after the provider's success, before the outcome, reads back Uncertain", func(t *testing.T) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		id, err := j.Begin(JournalAttach, nicKey("i1"))
		if err != nil {
			t.Fatal(err)
		}
		j.fault = func(step string, _ *JournalEntry) error {
			if step == faultAppend {
				return errors.New("crash")
			}
			return nil
		}
		if err := j.End(id, JournalCompleted, ""); err == nil {
			t.Fatal("the outcome's write fails")
		}
		k := openVerified(t, dir, j.Annotation())
		es := k.Unresolved()
		if len(es) != 1 || es[0].State != JournalUncertain || !es[0].Open {
			t.Fatalf("unresolved %+v", es)
		}
	})
	t.Run("a release of an earlier session that never ended leaves its key open, and is no unresolved operation", func(t *testing.T) {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		id, _ := j.Begin(JournalAttach, nicKey("i1"))
		_ = j.End(id, JournalCompleted, "")
		if _, err := j.Begin(JournalDetach, nicKey("i1")); err != nil {
			t.Fatal(err)
		}
		k := openVerified(t, dir, j.Annotation())
		if len(k.Unresolved()) != 0 {
			t.Fatalf("unresolved %+v", k.Unresolved())
		}
		if len(k.OpenAttachments()) != 1 {
			t.Fatalf("open %+v", k.OpenAttachments())
		}
	})
	t.Run("this session's calls still pending at quiescence are Uncertain", func(t *testing.T) {
		j := openVerified(t, initDir(t), "")
		if _, err := j.Begin(JournalUpdatePower, machineKey("i1", 1)); err != nil {
			t.Fatal(err)
		}
		if err := j.Abandon(); err != nil {
			t.Fatal(err)
		}
		if es := j.Unresolved(); len(es) != 1 || es[0].State != JournalUncertain {
			t.Fatalf("unresolved %+v", es)
		}
	})
}

// TestJournalAttachments: keys, idempotence and release outcomes.
func TestJournalAttachments(t *testing.T) {
	j := openVerified(t, initDir(t), "")
	a, _ := j.Begin(JournalAttach, nicKey("i1"))
	_ = j.End(a, JournalCompleted, "")
	// A repeated attach of the open key adds no second attachment.
	b, _ := j.Begin(JournalAttach, nicKey("i1"))
	_ = j.End(b, JournalCompleted, "")
	// An answered error keeps another key open.
	c, _ := j.Begin(JournalAttach, nicKey("i2"))
	_ = j.End(c, JournalFailed, "INTERNAL")
	if got := len(j.OpenAttachments()); got != 2 {
		t.Fatalf("%d open attachments, want 2 (i1 once, i2 possibly attached)", got)
	}
	// A failed release leaves its key open.
	d, _ := j.Begin(JournalDetach, nicKey("i2"))
	_ = j.End(d, JournalFailed, "UNAVAILABLE")
	if got := len(j.OpenAttachments()); got != 2 {
		t.Fatalf("%d open attachments after a failed release, want 2", got)
	}
	// A Done release closes exactly its key.
	e, _ := j.Begin(JournalDetach, nicKey("i2"))
	_ = j.End(e, JournalCompleted, "")
	open := j.OpenAttachments()
	if len(open) != 1 || open[0].Key != nicKey("i1") {
		t.Fatalf("open %+v, want i1's", open)
	}
	// An uncertain attach is resolved by its key's Done release only at a
	// plugin that promises safe retry of Attach: elsewhere a delayed copy of
	// the attach may still set it up, and it stays open and unresolved.
	f, _ := j.BeginPromised(JournalAttach, nicKey("i3"), "evpn")
	_ = j.Abandon()
	if len(j.Unresolved()) != 1 {
		t.Fatal("i3's attach is uncertain")
	}
	g, _ := j.Begin(JournalDetach, nicKey("i3"))
	_ = j.End(g, JournalCompleted, "")
	if len(j.Unresolved()) != 1 || len(j.OpenAttachments()) != 2 {
		t.Fatalf("unresolved %+v, open %+v: a release at a plugin without safe retry resolves nothing", j.Unresolved(), j.OpenAttachments())
	}
	g, _ = j.Begin(JournalDetach, nicKey("i3"))
	_ = j.EndSafe(g, JournalCompleted, "", "evpn")
	if len(j.Unresolved()) != 0 || len(j.OpenAttachments()) != 1 {
		t.Fatalf("unresolved %+v, open %+v", j.Unresolved(), j.OpenAttachments())
	}
	_ = f
	// A release of a full filesystem is still possible: Begin fails, the
	// caller makes the call without a record, the key stays open.
	j.fault = func(step string, _ *JournalEntry) error { return syscall.ENOSPC }
	if _, err := j.Begin(JournalDetach, nicKey("i1")); !errors.Is(err, ErrJournalUnwritable) {
		t.Fatalf("got %v", err)
	}
	if len(j.OpenAttachments()) != 1 {
		t.Fatal("an unrecorded release leaves its key open")
	}
}

// TestJournalCreateResolution: an uncertain create resolves only when its
// machine is listed.
func TestJournalCreateResolution(t *testing.T) {
	j := openVerified(t, initDir(t), "")
	_, _ = j.Begin(JournalCreateMachine, machineKey("i1", 1))
	_, _ = j.Begin(JournalCreateMachine, machineKey("i2", 1))
	_ = j.Abandon()
	if err := j.ResolveListed([]*machinev1alpha1.Machine{{Ref: &machinev1alpha1.MachineRef{Id: "i1", Epoch: 1}}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	un := j.Unresolved()
	if len(un) != 1 || un[0].Key.Machine != "i2" {
		t.Fatalf("unresolved %+v: an absent machine resolves nothing", un)
	}
}

// TestJournalCompaction injects a crash at each step and reads the journal
// back valid, old or new, with every unresolved intent, every open
// attachment and every audit record.
func TestJournalCompaction(t *testing.T) {
	for _, step := range []string{faultCompactWritten, faultCompactSynced, faultCompactRenamed, faultCompactDirSynced, ""} {
		t.Run("crash after "+step, func(t *testing.T) {
			dir := initDir(t)
			j := openVerified(t, dir, "")
			old := time.Now().Add(-8 * 24 * time.Hour)
			j.now = func() time.Time { return old }
			closed, _ := j.Begin(JournalCreateMachine, machineKey("old", 1))
			_ = j.End(closed, JournalCompleted, "")
			j.now = time.Now
			_, _ = j.Begin(JournalCreateMachine, machineKey("unsure", 1))
			a, _ := j.Begin(JournalAttach, nicKey("i1"))
			_ = j.End(a, JournalCompleted, "")
			_ = j.Abandon()
			ann := j.Annotation()
			j.fault = func(s string, _ *JournalEntry) error {
				if s == step {
					return errors.New("crash")
				}
				return nil
			}
			err := j.Compact(nil)
			if step != "" && err == nil {
				t.Fatal("the injected crash fails the compaction")
			}
			k := openVerified(t, dir, ann)
			if len(k.Unresolved()) != 1 || len(k.OpenAttachments()) != 1 || len(k.Audits()) != 1 {
				t.Fatalf("after a crash at %q: unresolved %d, open %d, audits %d", step, len(k.Unresolved()), len(k.OpenAttachments()), len(k.Audits()))
			}
			if step == "" {
				if len(k.Entries()) != 2 {
					t.Fatalf("a closed entry older than 7 days is dropped: %+v", k.Entries())
				}
				if k.Annotation() == ann {
					t.Fatal("a compaction raises the generation")
				}
			}
		})
	}
}

// TestJournalResolve: an operator's resolution needs the host lock, and is
// audited.
func TestJournalResolve(t *testing.T) {
	dir := initDir(t)
	j := openVerified(t, dir, "")
	id, _ := j.Begin(JournalCreateMachine, machineKey("i1", 1))
	_ = j.Abandon()
	ann := j.Annotation()
	lockFile := filepath.Join(t.TempDir(), "lock")
	held, err := LockHost(t.Context(), lockFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := ResolveJournal(dir, lockFile, id, "absent", "checked by hand", "alice", "boot-2"); err == nil || !strings.Contains(err.Error(), "running") {
		t.Fatalf("a resolve beside a running computelet: %v", err)
	}
	_ = held.Release()
	if err := ResolveJournal(dir, lockFile, id, "absent", "checked by hand", "alice", "boot-2"); err != nil {
		t.Fatal(err)
	}
	k := openVerified(t, dir, ann)
	if len(k.Unresolved()) != 0 {
		t.Fatal("resolved")
	}
	res := k.Resolutions()
	if len(res) != 1 || res[0].Operator != "alice" || res[0].Entry != id || res[0].Outcome != "absent" || res[0].BootID != "boot-2" || res[0].Reason != "checked by hand" {
		t.Fatalf("resolutions %+v", res)
	}
}

// TestJournalInit: init refuses an existing journal, and --replacing
// records the replacement in the first, audited record.
func TestJournalInit(t *testing.T) {
	dir := initDir(t)
	_ = openVerified(t, dir, "")
	if _, err := InitJournal(dir, "", "installer", "boot-1"); err == nil {
		t.Fatal("init over an existing journal")
	}
	fresh := t.TempDir()
	if _, err := InitJournal(fresh, "3b7e0000-0000-4000-8000-000000000000", "bob", "boot-3"); err != nil {
		t.Fatal(err)
	}
	j := openVerified(t, fresh, "")
	aud := j.Audits()
	if len(aud) != 1 || aud[0].Replacing != "3b7e0000-0000-4000-8000-000000000000" || aud[0].Operator != "bob" {
		t.Fatalf("audits %+v", aud)
	}
}

// TestMemoryJournal: without a directory the journal is in memory, usable
// at once, and names no journal on the Lease.
func TestMemoryJournal(t *testing.T) {
	j := OpenJournal("")
	if err := j.Verify("anything/3"); err != nil {
		t.Fatal(err)
	}
	if j.Annotation() != "" {
		t.Fatal("a memory journal is no evidence")
	}
	if _, err := j.Begin(JournalCreateMachine, machineKey("i1", 1)); err != nil {
		t.Fatal(err)
	}
}

// The migration calls share the operation journal, keyed by their attempt
// ([af] §4.19, §4.22.1): a call issued and never answered reads back
// Uncertain once the computelet restarts (a new session), never as a call
// that did not happen; an answered one keeps its outcome and phase. An
// attempt stays bound to its machine and endpoint, and Forget retires a
// machine's attempts, and no other's.
func TestJournalMigrationCallsSurviveARestart(t *testing.T) {
	dir := initDir(t)
	ref := &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 1}
	j := openVerified(t, dir, "")
	if _, err := j.BeginAttempt(JournalMigrate, "a1", ref, "fake://t"); err != nil {
		t.Fatal(err)
	}
	c, err := j.BeginAttempt(JournalCancelMigration, "a1", ref, "fake://t")
	if err != nil {
		t.Fatal(err)
	}
	if err := j.EndAttempt(c, JournalFailed, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED, "refused"); err != nil {
		t.Fatal(err)
	}
	if ops, _ := j.AttemptCalls("a1"); ops[JournalMigrate].State != JournalPending {
		t.Errorf("an issued Migrate reads %v in its own session, want Pending", ops[JournalMigrate].State)
	}
	ann := j.Annotation()
	_ = j.Close()

	restarted := openVerified(t, dir, ann)
	ops, ok := restarted.AttemptCalls("a1")
	if !ok {
		t.Fatal("the attempt's calls are gone after a restart")
	}
	if got := ops[JournalMigrate]; got.State != JournalUncertain || got.Key.Endpoint != "fake://t" || got.Key.Machine != "ci-web" || got.Key.MachineUID != "m" || got.Key.Epoch != 1 {
		t.Errorf("the unanswered Migrate reads %+v after a restart, want Uncertain, bound to its machine and endpoint", got)
	}
	if got := ops[JournalCancelMigration]; got.State != JournalFailed {
		t.Errorf("the refused CancelMigration reads %+v after a restart", got)
	}
	if u := restarted.Unresolved(); len(u) != 1 || u[0].Op != JournalMigrate {
		t.Errorf("unresolved %+v, want the Migrate alone", u)
	}

	if _, err := restarted.BeginAttempt(JournalMigrate, "a1", ref, "fake://other"); !errors.Is(err, ErrInvalid) {
		t.Errorf("the attempt named with another endpoint: %v, want ErrInvalid", err)
	}
	if _, err := restarted.BeginAttempt(JournalMigrate, "a1", &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 2}, "fake://t"); !errors.Is(err, ErrInvalid) {
		t.Errorf("the attempt named with another epoch: %v, want ErrInvalid", err)
	}
	if _, err := restarted.BeginAttempt(JournalMigrate, "", ref, "fake://t"); !errors.Is(err, ErrInvalid) {
		t.Errorf("a migration call without an attempt: %v, want ErrInvalid", err)
	}
	other := &machinev1alpha1.MachineRef{Id: "ci-db", MachineId: "m2", Epoch: 1}
	if _, err := restarted.BeginAttempt(JournalMigrate, "a2", other, "fake://t"); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Forget("ci-web"); err != nil {
		t.Fatal(err)
	}
	if _, ok := restarted.AttemptCalls("a1"); ok {
		t.Error("a1 is held after its machine was forgotten")
	}
	if _, ok := restarted.AttemptCalls("a2"); !ok {
		t.Error("another machine's attempt was forgotten")
	}
	for _, u := range restarted.Unresolved() {
		if u.Key.Attempt == "a1" {
			t.Errorf("the retired machine's Migrate is still unresolved: %+v", u)
		}
	}
	// A retired attempt binds nothing: its id names no call again, and the
	// journal does not refuse it.
	if _, err := restarted.BeginAttempt(JournalMigrate, "a1", ref, "fake://other"); err != nil {
		t.Errorf("a retired attempt still binds: %v", err)
	}
}

// An unanswered Migrate is an unresolved operation until a later call of
// its attempt is answered, which establishes the attempt's outcome at the
// provider ([af] §4.19): an answer resolves it, a refusal or another
// unanswered call does not, and an answer for another attempt does not.
func TestJournalAnsweredCallResolvesItsAttempt(t *testing.T) {
	j := OpenJournal("")
	ref := &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 1}
	call := func(op JournalOp, attempt string, state JournalState, phase machinev1alpha1.MigrationPhase) {
		t.Helper()
		id, err := j.BeginAttempt(op, attempt, ref, "fake://t")
		if err != nil {
			t.Fatal(err)
		}
		if err := j.EndAttempt(id, state, phase, ""); err != nil {
			t.Fatal(err)
		}
	}
	call(JournalMigrate, "a1", JournalUncertain, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED)
	call(JournalMigrate, "a2", JournalUncertain, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED)
	call(JournalCancelMigration, "a1", JournalFailed, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED)
	call(JournalCancelMigration, "a1", JournalUncertain, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED)
	if got := len(j.Unresolved()); got != 3 {
		t.Fatalf("%d unresolved, want the two Migrates and the unanswered CancelMigration", got)
	}
	call(JournalCancelMigration, "a1", JournalCompleted, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED)
	u := j.Unresolved()
	if len(u) != 1 || u[0].Key.Attempt != "a2" {
		t.Fatalf("unresolved %+v, want a2's Migrate alone", u)
	}
	ops, _ := j.AttemptCalls("a1")
	if got := ops[JournalCancelMigration]; got.State != JournalCompleted || got.Phase != "MIGRATION_PHASE_CANCELLED" {
		t.Errorf("a1's CancelMigration reads %+v, want Completed CANCELLED", got)
	}
	call(JournalMigrate, "a2", JournalCompleted, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING)
	if u := j.Unresolved(); len(u) != 0 {
		t.Errorf("unresolved %+v after a2's Migrate was answered, want none", u)
	}
}

// A computelet repeats its calls for a machine that runs at each resync. However long
// that goes on, the journal keeps one entry of each call and boot, and what was not yet
// compacted. A release closes that one entry.
func TestJournalDoesNotGrowWithRepeats(t *testing.T) {
	const machines, passes = 3, 1000
	dir := fastDir(t)
	j := openVerified(t, dir, "")
	j.SetBoot("boot-1")
	calls := func(n int) map[JournalOp]JournalKey {
		attach, stage, create := passKeys(n)
		return map[JournalOp]JournalKey{JournalAttach: attach, JournalStage: stage, JournalCreateMachine: create}
	}
	most := 0
	for range passes {
		for n := range machines {
			for op, key := range calls(n) {
				id, err := j.Begin(op, key)
				if err != nil {
					t.Fatal(err)
				}
				if err := j.End(id, JournalCompleted, ""); err != nil {
					t.Fatal(err)
				}
			}
		}
		most = max(most, len(j.entries))
		if j.NeedsCompaction() {
			if err := j.Compact(nil); err != nil {
				t.Fatal(err)
			}
			if got := len(j.entries); got != 3*machines {
				t.Fatalf("%d entries after a compaction, want one of each call: %d", got, 3*machines)
			}
		}
	}
	if limit := 3*machines + journalCompactAfter/2 + 3*machines; most > limit {
		t.Errorf("the journal held %d entries, want at most %d", most, limit)
	}
	if err := j.Compact(nil); err != nil {
		t.Fatal(err)
	}
	attach, stage, _ := passKeys(0)
	for op, key := range map[JournalOp]JournalKey{JournalDetach: attach, JournalUnstage: stage} {
		id, _ := j.Begin(op, key)
		before := j.appended
		if err := j.End(id, JournalCompleted, ""); err != nil {
			t.Fatal(err)
		}
		if n := j.appended - before; n != 2 {
			t.Errorf("%s wrote %d lines for its outcome and the entry that it closed, want 2", op, n)
		}
	}
	k := openVerified(t, dir, j.Annotation())
	if open := k.OpenAttachments(); len(open) != 2*(machines-1) {
		t.Errorf("after a restart %d attachments are open, want those of the other machines: %+v", len(open), open)
	}
}

// A migration call is kept by a compaction until its machine is retired:
// it binds its attempt, however old; once retired it goes like any closed
// entry.
func TestJournalCompactionKeepsAttemptsUntilRetired(t *testing.T) {
	dir := initDir(t)
	j := openVerified(t, dir, "")
	ref := &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m", Epoch: 1}
	j.now = func() time.Time { return time.Now().Add(-8 * 24 * time.Hour) }
	id, _ := j.BeginAttempt(JournalMigrate, "a1", ref, "fake://t")
	_ = j.EndAttempt(id, JournalCompleted, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED, "")
	j.now = time.Now
	if err := j.Compact(nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := j.AttemptCalls("a1"); !ok {
		t.Fatal("a compaction dropped an attempt whose machine is not retired")
	}
	if err := j.Forget("ci-web"); err != nil {
		t.Fatal(err)
	}
	if err := j.Compact(nil); err != nil {
		t.Fatal(err)
	}
	if e := j.Entries(); len(e) != 0 {
		t.Errorf("a retired attempt older than 7 days is kept: %+v", e)
	}
}

// So is the decision that a target keeps its guest's memory, also for a receive
// that names no attempt: dropped, it would be made a second time.
func TestJournalCompactionKeepsTheMemoryDecision(t *testing.T) {
	for _, attempt := range []string{"", "a1"} {
		j := openVerified(t, initDir(t), "")
		key := JournalKey{Machine: "ci-web", MachineUID: "m", Epoch: 2, Attempt: attempt}
		j.now = func() time.Time { return time.Now().Add(-8 * 24 * time.Hour) }
		if err := j.KeepMemory(key); err != nil {
			t.Fatal(err)
		}
		j.now = time.Now
		if err := j.Compact(nil); err != nil {
			t.Fatal(err)
		}
		if !j.KeepsMemory(key) {
			t.Fatalf("attempt %q: a compaction dropped the decision of a machine that is not retired", attempt)
		}
		next := key
		next.Epoch = 3
		if j.KeepsMemory(next) {
			t.Fatalf("attempt %q: the decision holds for the next epoch", attempt)
		}
		if err := errors.Join(j.Forget("ci-web"), j.Compact(nil)); err != nil {
			t.Fatal(err)
		}
		if e := j.Entries(); len(e) != 0 {
			t.Errorf("attempt %q: a retired decision older than 7 days is kept: %+v", attempt, e)
		}
	}
}

// A call the ending session refused was never made: journalled Failed, not
// Uncertain, so it leaves no unresolved operation behind. Only the
// session's own refusal counts: a provider answering UNAVAILABLE with the
// same words is a call that may have taken effect.
func TestJournalStateOfARefusedCall(t *testing.T) {
	s := NewSession(OpenJournal(""))
	if err := s.End(time.Second); err != nil {
		t.Fatal(err)
	}
	refused := s.Conn(nil, "").Invoke(t.Context(), machinev1alpha1.MachineRuntime_Migrate_FullMethodName, &machinev1alpha1.MigrateRequest{}, &machinev1alpha1.MigrateResponse{})
	if status.Code(refused) != codes.Unavailable {
		t.Errorf("the session's refusal is %v, want UNAVAILABLE", refused)
	}
	if got := journalState(fmt.Errorf("migrating: %w", refused)); got != JournalFailed {
		t.Errorf("a call the session refused: %v, want Failed", got)
	}
	if got := journalState(status.Error(codes.Unavailable, ErrSessionEnded.Error())); got != JournalUncertain {
		t.Errorf("a provider's UNAVAILABLE naming the session's end: %v, want Uncertain", got)
	}
	if got := journalState(status.Error(codes.Unavailable, "connection lost")); got != JournalUncertain {
		t.Errorf("an unanswered call: %v, want Uncertain", got)
	}
}

// TestJournalAttemptResolution: an uncertain Migrate or CancelMigration is
// resolved by a listed machine of its ERI id, Machine UID and epoch that
// reports a migration of its attempt and endpoint, in any phase, whatever
// session, incarnation or boot made the call. Nothing else listed resolves
// it, and no new session (a restart, a reboot) does.
func TestJournalAttemptResolution(t *testing.T) {
	ref := &machinev1alpha1.MachineRef{Id: "i1", MachineId: "m-i1", Epoch: 1}
	listing := func(id, machineUID string, epoch int64, attempt, endpoint string, phase machinev1alpha1.MigrationPhase) []*machinev1alpha1.Machine {
		m := &machinev1alpha1.Machine{Ref: &machinev1alpha1.MachineRef{Id: id, MachineId: machineUID, Epoch: epoch}}
		if attempt != "" {
			m.Migration = &machinev1alpha1.MigrationStatus{AttemptId: attempt, TargetEndpoint: endpoint, Phase: phase}
		}
		return []*machinev1alpha1.Machine{m}
	}
	const (
		running   = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING
		failed    = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED
		cancelled = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED
	)
	for _, tc := range []struct {
		name     string
		listed   []*machinev1alpha1.Machine
		resolved bool
	}{
		{"the attempt running", listing("i1", "m-i1", 1, "a1", "fake://t", running), true},
		{"the attempt failed", listing("i1", "m-i1", 1, "a1", "fake://t", failed), true},
		{"the attempt cancelled", listing("i1", "m-i1", 1, "a1", "fake://t", cancelled), true},
		{"another attempt", listing("i1", "m-i1", 1, "a2", "fake://t", running), false},
		{"no migration", listing("i1", "m-i1", 1, "", "", 0), false},
		{"another epoch", listing("i1", "m-i1", 2, "a1", "fake://t", running), false},
		{"another Machine UID", listing("i1", "m-other", 1, "a1", "fake://t", running), false},
		{"another endpoint", listing("i1", "m-i1", 1, "a1", "fake://other", running), false},
		{"another machine", listing("i2", "m-i1", 1, "a1", "fake://t", running), false},
		{"nothing listed", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := initDir(t)
			// An earlier incarnation's session, in an earlier boot, made
			// the calls and ended before their answers.
			old := openVerified(t, dir, "")
			old.SetHostUID("u-old")
			_, _ = old.BeginAttempt(JournalMigrate, "a1", ref, "fake://t")
			_, _ = old.BeginAttempt(JournalCancelMigration, "a1", ref, "fake://t")
			_ = old.Close()

			j := openVerified(t, dir, old.Annotation())
			j.SetHostUID("u-new")
			if len(j.Unresolved()) != 2 {
				t.Fatalf("unresolved %+v, want the Migrate and the CancelMigration", j.Unresolved())
			}
			if err := j.ResolveListed(tc.listed, nil, nil); err != nil {
				t.Fatal(err)
			}
			if got := len(j.Unresolved()) == 0; got != tc.resolved {
				t.Fatalf("unresolved %+v, want resolved %v", j.Unresolved(), tc.resolved)
			}
			// The resolution is durable, and no new session alone resolves.
			k := openVerified(t, dir, j.Annotation())
			if got := len(k.Unresolved()) == 0; got != tc.resolved {
				t.Fatalf("after a restart: unresolved %+v, want resolved %v", k.Unresolved(), tc.resolved)
			}
		})
	}
}

// TestJournalCrashPoints: a crash once an intent is durable, or once its
// call was answered and before its outcome is recorded (Options.JournalFault
// at JournalFaultIntentRecorded, JournalFaultOutcome), leaves the intent,
// which the next session reads back Uncertain (design §7 #38 (d), (e)).
func TestJournalCrashPoints(t *testing.T) {
	crash := errors.New("crashed")
	for _, point := range []string{JournalFaultIntentRecorded, JournalFaultOutcome} {
		dir := initDir(t)
		j := openVerified(t, dir, "")
		ann := j.Annotation()
		j.fault = func(step string, _ *JournalEntry) error {
			if step == point {
				return crash
			}
			return nil
		}
		id, err := j.Begin(JournalCreateMachine, machineKey("x", 1))
		if point == JournalFaultIntentRecorded {
			if !errors.Is(err, ErrJournalUnwritable) || !errors.Is(err, crash) {
				t.Fatalf("%s: Begin answered %v", point, err)
			}
		} else {
			if err != nil {
				t.Fatalf("%s: Begin: %v", point, err)
			}
			if err := j.End(id, JournalCompleted, ""); !errors.Is(err, crash) {
				t.Fatalf("%s: End answered %v", point, err)
			}
		}
		_ = j.Close()
		next := openVerified(t, dir, ann)
		if u := next.Unresolved(); len(u) != 1 || u[0].Op != JournalCreateMachine || u[0].State != JournalUncertain {
			t.Fatalf("%s: the next session reads %+v, want the create Uncertain", point, u)
		}
	}
}

// TestUnstagedByIsThePluginsAnswer: only an Unstage answered OK is evidence
// that the plugin released the attachment. An operator who resolves its
// uncertain Stage as absent closes it, and proves nothing of the plugin.
func TestUnstagedByIsThePluginsAnswer(t *testing.T) {
	key := JournalKey{Kind: AttachmentVolume, Attachment: "cv-1", Name: "vu-1", Epoch: 1, Plugin: "a.test"}
	call := func(j *Journal, op JournalOp, state JournalState) uint64 {
		t.Helper()
		id, err := j.Begin(op, key)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.End(id, state, ""); err != nil {
			t.Fatal(err)
		}
		return id
	}
	dir := initDir(t)
	j := openVerified(t, dir, "")
	stage := call(j, JournalStage, JournalUncertain)
	call(j, JournalUnstage, JournalFailed)
	annotation := j.Annotation()
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ResolveJournal(dir, filepath.Join(t.TempDir(), "lock"), stage, "absent", "looked at the host", "op", "boot-1"); err != nil {
		t.Fatal(err)
	}
	j = openVerified(t, dir, annotation)
	if _, staged, err := j.StagedBy("cv-1"); staged || err != nil {
		t.Fatalf("staged %v (%v) after the operator resolved it as absent", staged, err)
	}
	if j.UnstagedBy("cv-1") != "" {
		t.Fatal("an Unstage that failed counts as the plugin's release")
	}

	call(j, JournalStage, JournalCompleted)
	call(j, JournalUnstage, JournalCompleted)
	if a, b := j.UnstagedBy("cv-1"), j.UnstagedBy("cv-2"); a != "a.test" || b != "" {
		t.Fatalf("cv-1 was unstaged by %q, cv-2 by %q; want only cv-1, by a.test", a, b)
	}
}
