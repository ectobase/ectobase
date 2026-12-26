// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// twins are two journals that record the same calls: the first compacts by rule, the
// second drops nothing for a newer entry.
type twins struct {
	t    *testing.T
	rng  *rand.Rand
	rule func(map[uint64]*JournalEntry) []uint64
	// memoryOnly: the first drops entries from its memory between its compactions.
	memoryOnly bool
	dirs       [2]string
	j          [2]*Journal
	ann        [2]string
	boot       int
	now        time.Time
	history    []string
	// midCall counts the compactions while a call was under way.
	midCall int
}

func newTwins(t *testing.T, seed uint64, rule func(map[uint64]*JournalEntry) []uint64, memoryOnly bool) *twins {
	w := &twins{t: t, rng: rand.New(rand.NewPCG(seed, 0)), rule: rule, memoryOnly: memoryOnly, dirs: [2]string{fastDir(t), fastDir(t)}, now: time.Now()}
	if err := w.open(); err != nil {
		t.Fatal(err)
	}
	return w
}

// fastDir initialises a journal in memory-backed storage, where there is any: the
// crashes are injected, and these journals are synced a hundred thousand times.
func fastDir(t *testing.T) string {
	dir, err := os.MkdirTemp("/dev/shm", "journal-")
	if err != nil {
		return initDir(t)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if _, err := InitJournal(dir, "", "installer", "boot-1"); err != nil {
		t.Fatal(err)
	}
	return dir
}

func (w *twins) logf(format string, args ...any) {
	w.history = append(w.history, fmt.Sprintf(format, args...))
}

// open has the next process read both journals: the last one crashed or was stopped.
func (w *twins) open() error {
	for i := range w.j {
		if w.j[i] != nil {
			_ = w.j[i].Close()
		}
		j := OpenJournal(w.dirs[i])
		j.now = func() time.Time { return w.now }
		j.replaced = func(map[uint64]*JournalEntry) []uint64 { return nil }
		if i == 0 {
			j.replaced = w.rule
		}
		j.SetHostUID("host")
		j.SetBoot(fmt.Sprintf("boot-%d", w.boot))
		if err := j.Verify(w.ann[i]); err != nil {
			return err
		}
		w.j[i] = j
	}
	return nil
}

func (w *twins) both(f func(int, *Journal) error) error {
	return errors.Join(f(0, w.j[0]), f(1, w.j[1]))
}

// compact compacts both. crash, if set, is the step at which the process dies.
func (w *twins) compact(crash string) error {
	w.logf("compaction, crash after %q", crash)
	if w.memoryOnly {
		for _, id := range w.rule(w.j[0].entries) {
			delete(w.j[0].entries, id)
		}
		if crash == "" {
			return nil
		}
		return w.open()
	}
	err := w.both(func(i int, j *Journal) error {
		j.fault = func(step string, _ *JournalEntry) error {
			if step == crash {
				return errors.New("crash")
			}
			return nil
		}
		defer func() { j.fault = nil }()
		if err := j.Compact(map[string]bool{}); err != nil && crash == "" {
			return err
		}
		w.ann[i] = cmpOr(j.Annotation(), w.ann[i])
		return nil
	})
	if err != nil || crash == "" {
		return err
	}
	return w.open()
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// ruleKeys are what the calls of machine n act on.
func ruleKeys(n int, plugin string) (nic, vol, machine JournalKey) {
	id := strconv.Itoa(n)
	return JournalKey{Kind: AttachmentNetwork, Attachment: "cn-" + id, MachineUID: "m-" + id, Epoch: 1, Name: "eth0", Plugin: "evpn"},
		JournalKey{Kind: AttachmentVolume, Attachment: "cv-" + id, Epoch: 1, Name: "vu-" + id, Plugin: plugin},
		JournalKey{Machine: "ci-" + id, MachineUID: "m-" + id, Epoch: 1}
}

var rulePlugins = []string{"krbd", "nvme"}

// step makes one random step in both journals.
func (w *twins) step() error {
	pick := func(from ...string) string { return from[w.rng.IntN(len(from))] }
	nic, vol, machine := ruleKeys(w.rng.IntN(2), pick(rulePlugins...))
	// A volume that is staged is only ever acted on through the plugin that staged it.
	if plugin, staged, err := w.j[1].StagedBy(vol.Attachment); err == nil && staged {
		vol.Plugin = plugin
	}
	switch p := w.rng.IntN(100); {
	case p < 78:
		op, key := JournalAttach, nic
		switch p % 3 {
		case 1:
			op, key = JournalStage, vol
		case 2:
			op, key = JournalCreateMachine, machine
		}
		if p >= 62 { // what a resync repeats comes far more often than its end
			op = map[JournalOp]JournalOp{JournalAttach: JournalDetach, JournalStage: JournalUnstage, JournalCreateMachine: JournalDeleteMachine}[op]
		}
		return w.call(op, key, pick("", "p1", "p2"), pick("", "p1", "p2"))
	case p < 86:
		return w.compact("")
	case p < 90:
		return w.compact(pick(faultCompactWritten, faultCompactSynced, faultCompactRenamed, faultCompactDirSynced))
	case p < 93:
		w.boot++
		w.logf("reboot into boot-%d", w.boot)
		return w.open()
	case p < 95:
		w.now = w.now.Add(5 * 24 * time.Hour)
		w.logf("5 days")
	case p < 96:
		w.logf("the runtime lists %s", machine.Machine)
		return w.both(func(_ int, j *Journal) error {
			return j.ResolveListed([]*machinev1alpha1.Machine{{Ref: ref(machine)}}, nil, nil)
		})
	case p < 97:
		w.logf("forget %s", machine.Machine)
		return w.both(func(_ int, j *Journal) error { return j.Forget(machine.Machine) })
	case p < 99:
		w.logf("Migrate of %s", machine.Machine)
		return w.both(func(_ int, j *Journal) error {
			id, err := j.BeginAttempt(JournalMigrate, "a-"+machine.Machine, ref(machine), "fake://t")
			if err != nil {
				return err
			}
			return j.EndAttempt(id, JournalCompleted, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING, "")
		})
	default:
		w.logf("the memory of %s is kept, and its Promote barred", machine.Machine)
		return w.both(func(_ int, j *Journal) error {
			return errors.Join(j.KeepMemory(machine), j.BarPromote(machine, ReasonMemoryDropped, ""))
		})
	}
	return nil
}

func ref(k JournalKey) *machinev1alpha1.MachineRef {
	return &machinev1alpha1.MachineRef{Id: k.Machine, MachineId: k.MachineUID, Epoch: k.Epoch}
}

// call makes one call in both: its intent, perhaps a compaction while it is under way,
// and its outcome, or a crash before that. promised and answers are the providers that
// promise safe retry as it is made, and as it is answered.
func (w *twins) call(op JournalOp, key JournalKey, promised, answers string) error {
	w.logf("%s %s, promised by %q", op, key.describe(), promised)
	var ids [2]uint64
	if err := w.both(func(i int, j *Journal) (err error) {
		ids[i], err = j.BeginPromised(op, key, promised)
		return err
	}); err != nil {
		return err
	}
	if w.rng.IntN(5) == 0 {
		w.midCall++
		if err := w.compact(""); err != nil {
			return err
		}
		for i, j := range w.j {
			if e := j.entries[ids[i]]; e == nil || e.State != JournalPending {
				return fmt.Errorf("the compaction took the call under way: %+v", e)
			}
		}
	}
	state, message := JournalCompleted, ""
	switch o := w.rng.IntN(20); {
	case o == 0:
		w.logf("  a crash before its answer")
		return w.open()
	case o == 1:
		w.logf("  still blocked when the session ends")
		return w.both(func(_ int, j *Journal) error { return j.Abandon() })
	case o < 4 && !releases(op):
		state, message, answers = JournalUncertain, "no answer", ""
	case o < 6:
		state, message, answers = JournalFailed, "refused", ""
	case o < 9 && releases(op):
		state, message, answers = JournalFailed, answeredNotFound, ""
	}
	w.logf("  %s %s, by %q", state, message, answers)
	return w.both(func(i int, j *Journal) error { return j.EndSafe(ids[i], state, message, answers) })
}

// read is what the journal's readers learn from j. Entries that were answered are told
// without their IDs, sessions and times.
func read(j *Journal) map[string]string {
	out := map[string]string{}
	keys := func(entries []JournalEntry) []string {
		var k []string
		for _, e := range entries {
			k = append(k, fmt.Sprintf("%s %+v", e.Op, e.Key))
		}
		slices.Sort(k)
		return slices.Compact(k)
	}
	// Those without an answer are the very same entries.
	unanswered := func(entries []JournalEntry) (s string) {
		for _, e := range entries {
			e.Session = "" // each journal has sessions of its own
			s += fmt.Sprintf("%+v ", e)
		}
		return s
	}
	out["Unresolved"] = unanswered(j.Unresolved())
	attachments, machines := j.heldNow()
	out["heldNow, machines"] = unanswered(machines)
	out["heldNow, attachments"] = fmt.Sprint(keys(attachments))
	out["OpenAttachments"] = fmt.Sprint(keys(j.OpenAttachments()))
	out["attachmentsToSettle"] = fmt.Sprint(keys(j.attachmentsToSettle()))
	out["machinesToSettle"] = fmt.Sprint(slices.Sorted(maps.Keys(j.machinesToSettle())))
	out["forgotten"] = fmt.Sprint(keys(j.forgotten()))
	for n := range 2 {
		for _, plugin := range rulePlugins {
			nic, vol, machine := ruleKeys(n, plugin)
			by, staged, err := j.StagedBy(vol.Attachment)
			out["StagedBy "+vol.Attachment] = fmt.Sprint(by, staged, err)
			out["UnstagedBy "+vol.Attachment] = j.UnstagedBy(vol.Attachment)
			out["PromoteBarred "+machine.Machine] = j.PromoteBarred(machine)
			out["KeepsMemory "+machine.Machine] = fmt.Sprint(j.KeepsMemory(machine))
			calls, ok := j.AttemptCalls("a-" + machine.Machine)
			out["AttemptCalls "+machine.Machine] = fmt.Sprint(unanswered(slices.Collect(maps.Values(calls))), ok)
			for op, key := range map[JournalOp]JournalKey{JournalAttach: nic, JournalStage: vol, JournalCreateMachine: machine, JournalDetach: nic, JournalUnstage: vol} {
				what := fmt.Sprintf(" %s %s", op, key.describe())
				made, held := j.madeBy(op, key.Attachment)
				out["madeBy"+what] = fmt.Sprint(made, held)
				out["UnresolvedRetry"+what] = fmt.Sprint(j.UnresolvedRetry(op, key, "p1"), j.UnresolvedRetry(op, key, "p2"))
				out["Resolvable"+what] = fmt.Sprint(j.Resolvable(0, op, key))
				vm := vmCalls{machine: machine, attachments: []string{nic.Attachment, vol.Attachment}}
				out["HeldRetry"+what] = fmt.Sprint(j.HeldRetry(op, key, "p1", vm), j.HeldRetry(op, key, "p2", vm))
			}
		}
	}
	return out
}

// run makes steps random steps, and is the first difference that a reader sees, "" for
// none.
func (w *twins) run(steps int) string {
	for range steps {
		if err := w.step(); err != nil {
			w.t.Fatalf("%v, after\n%q", err, w.history)
		}
		with, without := read(w.j[0]), read(w.j[1])
		for _, what := range slices.Sorted(maps.Keys(without)) {
			if with[what] != without[what] {
				return fmt.Sprintf("%s:\nwith the rule    %s\nwithout the rule %s\nafter\n%q", what, with[what], without[what], w.history)
			}
		}
	}
	return ""
}

// TestReplacedEntriesChangeNoAnswer: two journals record the same random calls, and one
// drops the entries that a newer one replaces. After each call, crash, reboot, compaction
// (also while a call is under way) and jump in time, all readers say the same of both.
// ECTOBASE_JOURNAL_SEEDS runs another number of sequences.
func TestReplacedEntriesChangeNoAnswer(t *testing.T) {
	seeds := 20
	if v := os.Getenv("ECTOBASE_JOURNAL_SEEDS"); v != "" {
		var err error
		if seeds, err = strconv.Atoi(v); err != nil {
			t.Fatal(err)
		}
	}
	var with, without, midCall int
	for seed := range seeds {
		w := newTwins(t, uint64(seed), replaced, false)
		if diff := w.run(150); diff != "" {
			t.Fatalf("seed %d: %s", seed, diff)
		}
		if err := w.compact(""); err != nil {
			t.Fatal(err)
		}
		with, without, midCall = with+len(w.j[0].entries), without+len(w.j[1].entries), midCall+w.midCall
		_ = w.both(func(_ int, j *Journal) error { return j.Close() })
	}
	t.Logf("%d sequences, %d compactions while a call was under way: %d entries are left, and %d without the rule", seeds, midCall, with, without)
	if with >= without || midCall == 0 {
		t.Error("nothing was replaced, or no call was under way during a compaction")
	}
}

// TestReplacingTooMuchIsNoticed is the control: each rule here replaces more than it may,
// and the comparison above notices it. That an open entry is not replaced by a closed one
// has no row: a release closes every entry of its key, so no older one is ever open.
func TestReplacingTooMuchIsNoticed(t *testing.T) {
	// by replaces what may be replaced if a newer answered entry says the same but for
	// what same leaves out.
	by := func(may func(*JournalEntry) bool, same func(*answer)) func(map[uint64]*JournalEntry) []uint64 {
		of := func(e *JournalEntry) answer {
			a := answer{op: e.Op, key: e.Key, hostUID: e.HostUID, boot: e.Boot, reason: e.Reason, state: e.State, open: e.Open, notFound: e.Message == answeredNotFound}
			same(&a)
			return a
		}
		return func(entries map[uint64]*JournalEntry) (out []uint64) {
			newest := map[answer]uint64{}
			for id, e := range entries {
				if _, ok := e.answer(); ok {
					newest[of(e)] = max(newest[of(e)], id)
				}
			}
			for id, e := range entries {
				if may(e) && id < newest[of(e)] {
					out = append(out, id)
				}
			}
			return out
		}
	}
	answered := func(e *JournalEntry) bool { _, ok := e.answer(); return ok }
	pending := func(e *JournalEntry) bool { return answered(e) || e.unresolved() }
	for name, c := range map[string]struct {
		rule       func(map[uint64]*JournalEntry) []uint64
		memoryOnly bool
	}{
		"an uncertain call":                    {rule: by(pending, func(a *answer) { a.state = "" })},
		"a call of another boot":               {rule: by(answered, func(a *answer) { a.boot = "" })},
		"an OK by a refusal":                   {rule: by(answered, func(a *answer) { a.state = "" })},
		"a NotFound by another refusal":        {rule: by(answered, func(a *answer) { a.notFound = false })},
		"in the memory, and later in the file": {rule: replaced, memoryOnly: true},
	} {
		t.Run(name, func(t *testing.T) {
			for seed := range 200 {
				w := newTwins(t, uint64(seed), c.rule, c.memoryOnly)
				diff := w.run(150)
				_ = w.both(func(_ int, j *Journal) error { return j.Close() })
				if diff != "" {
					t.Logf("noticed in sequence %d", seed)
					return
				}
			}
			t.Error("not noticed in 200 sequences")
		})
	}
}
