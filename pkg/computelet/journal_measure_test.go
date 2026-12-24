// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// passKeys are the calls that a pass over the running machine vm repeats, with a
// volume and an interface: as the instance reconciler makes them.
func passKeys(vm int) (attach, stage, create JournalKey) {
	const uid = "3f0b1c52-6f0e-4d3b-9c69-%012d"
	machine := fmt.Sprintf(uid, vm)
	return JournalKey{Kind: AttachmentNetwork, Attachment: fmt.Sprintf(uid, 1e6+vm), MachineUID: machine, Epoch: 1, Name: "eth0", Plugin: "evpn"},
		JournalKey{Kind: AttachmentVolume, Attachment: fmt.Sprintf(uid, 2e6+vm), Name: fmt.Sprintf("pool/volume-%012d", vm), Epoch: 1, Plugin: "krbd"},
		JournalKey{Machine: fmt.Sprintf(uid, 3e6+vm), MachineUID: machine, Epoch: 1}
}

// aged is a journal on disk that holds what passes passes over vms running machines
// leave, a resync apart, the last one just now.
func aged(t *testing.T, vms, passes int, resync time.Duration) (dir string, j *Journal) {
	t.Helper()
	dir = initDir(t)
	j = openVerified(t, dir, "")
	at := time.Now().Add(-time.Duration(passes) * resync)
	for range passes {
		for vm := range vms {
			attach, stage, create := passKeys(vm)
			for _, c := range []struct {
				op  JournalOp
				key JournalKey
			}{{JournalAttach, attach}, {JournalStage, stage}, {JournalCreateMachine, create}} {
				began, ended := at, at.Add(time.Millisecond)
				j.entries[j.next] = &JournalEntry{ID: j.next, Session: j.session, HostUID: "3f0b1c52-6f0e-4d3b-9c69-000000000000", Boot: "3f0b1c52-6f0e-4d3b-9c69-111111111111",
					Op: c.op, Key: c.key, State: JournalCompleted, Open: attaches(c.op), BegunAt: began, EndedAt: &ended, Promised: "provider.example.com"}
				j.next++
			}
		}
		at = at.Add(resync)
	}
	j.boot = "3f0b1c52-6f0e-4d3b-9c69-111111111111"
	// As a computelet wrote it that kept every repeat.
	j.replaced = keepsRepeats
	if err := j.Compact(nil); err != nil {
		t.Fatal(err)
	}
	j.replaced = replaced
	return dir, j
}

func keepsRepeats(map[uint64]*JournalEntry) []uint64 { return nil }

func heap() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func took(f func()) time.Duration {
	start := time.Now()
	f()
	return time.Since(start).Round(10 * time.Microsecond)
}

// TestMeasureJournal measures what a journal of a given number of entries costs. It
// runs with ECTOBASE_CELL_MEASURE=1; ECTOBASE_CELL_MEASURE_PASSES are the passes, for
// 10 machines, separated by commas.
func TestMeasureJournal(t *testing.T) {
	if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
		t.Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
	}
	const vms = 10
	passes := "100,1000,10000"
	if v := os.Getenv("ECTOBASE_CELL_MEASURE_PASSES"); v != "" {
		passes = v
	}
	for _, p := range strings.Split(passes, ",") {
		n, err := strconv.Atoi(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Run(p, func(t *testing.T) {
			dir, j := aged(t, vms, n, DefaultResyncInterval)
			ann := j.Annotation()
			_ = j.Close()
			j = nil
			st, err := os.Stat(filepath.Join(dir, journalFile))
			if err != nil {
				t.Fatal(err)
			}
			before := heap()
			load := took(func() { j = OpenJournal(dir) })
			entries := len(j.entries)
			held := heap() - before
			if err := j.Verify(ann); err != nil {
				t.Fatal(err)
			}
			j.SetBoot("3f0b1c52-6f0e-4d3b-9c69-111111111111")
			compact := took(func() { err = j.Compact(nil) })
			if err != nil {
				t.Fatal(err)
			}
			attach, stage, _ := passKeys(0)
			left := len(j.entries)
			staged := took(func() { _, _, err = j.StagedBy(stage.Attachment) })
			if err != nil {
				t.Fatal(err)
			}
			call := took(func() {
				id, err := j.BeginPromised(JournalAttach, attach, "provider.example.com")
				if err != nil {
					t.Fatal(err)
				}
				j.Resolvable(id, JournalAttach, attach)
				if err := j.EndSafe(id, JournalCompleted, "", ""); err != nil {
					t.Fatal(err)
				}
			})
			open := len(j.select_(func(e *JournalEntry) bool { return e.Open && e.Key == attach }))
			release := took(func() {
				id, err := j.BeginPromised(JournalDetach, attach, "")
				if err != nil {
					t.Fatal(err)
				}
				if err := j.EndSafe(id, JournalCompleted, "", ""); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("entries %d, file %.1f MB (%d bytes each), heap %.1f MB (%d bytes each), load %v, compact %v (to %d entries), StagedBy %v, one repeated Attach %v, one Detach %v (closes %d open entries)",
				entries, float64(st.Size())/1e6, st.Size()/int64(entries), float64(held)/1e6, held/uint64(entries), load, compact, left, staged, call, release, open)
		})
	}
}

// TestMeasureFirstLoad measures the first start on the journal in
// ECTOBASE_CELL_MEASURE_JOURNAL, which an older computelet wrote: all that comes before
// the host's Lease is renewed. It works on a copy.
func TestMeasureFirstLoad(t *testing.T) {
	from := os.Getenv("ECTOBASE_CELL_MEASURE_JOURNAL")
	if from == "" {
		t.Skip("set ECTOBASE_CELL_MEASURE_JOURNAL to a journal's directory to measure")
	}
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(from)); err != nil {
		t.Fatal(err)
	}
	for _, start := range []string{"first", "second"} {
		st, err := os.Stat(filepath.Join(dir, journalFile))
		if err != nil {
			t.Fatal(err)
		}
		var j *Journal
		open := took(func() { j = OpenJournal(dir) })
		entries := len(j.entries)
		verify := took(func() { err = j.Verify("") })
		if err != nil {
			t.Fatal(err)
		}
		compact := took(func() { err = j.Compact(nil) })
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s start: %d entries, %d bytes: open %v, verify %v, compact %v to %d entries", start, entries, st.Size(), open, verify, compact, len(j.entries))
		_ = j.Close()
	}
}

// TestMeasureReleaseOnASlowDisk measures the release that finds the most repeats, just
// before a compaction, with 10 ms for each sync, by the number of machines on the host.
func TestMeasureReleaseOnASlowDisk(t *testing.T) {
	if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
		t.Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
	}
	for _, machines := range []int{1, 4, 50} {
		j := openVerified(t, initDir(t), "")
		for !j.NeedsCompaction() {
			for n := range machines {
				attach, stage, create := passKeys(n)
				for op, key := range map[JournalOp]JournalKey{JournalAttach: attach, JournalStage: stage, JournalCreateMachine: create} {
					id, err := j.Begin(op, key)
					if err != nil {
						t.Fatal(err)
					}
					if err := j.End(id, JournalCompleted, ""); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		j.fault = func(step string, _ *JournalEntry) error {
			if step == faultAppend {
				time.Sleep(10 * time.Millisecond)
			}
			return nil
		}
		attach, _, _ := passKeys(0)
		before := j.appended
		release := took(func() {
			id, err := j.Begin(JournalDetach, attach)
			if err != nil {
				t.Fatal(err)
			}
			if err := j.End(id, JournalCompleted, ""); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("%d machines, %d entries: a Detach syncs %d lines in %v", machines, len(j.entries), j.appended-before, release)
	}
}

// AgeJournal adds to the journal in dir, which no process has open, passes more of
// the completed calls that it holds of each running machine: what a computelet that
// ran for longer would have left there, a resync apart. It is for the measurement in
// the envtest suite.
func AgeJournal(dir string, passes int, resync time.Duration) (entries int, err error) {
	j := OpenJournal(dir)
	if err := j.Verify(""); err != nil {
		return 0, err
	}
	defer func() { _ = j.Close() }()
	type call struct {
		op  JournalOp
		key JournalKey
	}
	last := map[call]*JournalEntry{}
	for _, e := range j.entries {
		if e.State == JournalCompleted && (e.Open || e.Op == JournalCreateMachine) {
			last[call{e.Op, e.Key}] = e
		}
	}
	at := time.Now().Add(-time.Duration(passes) * resync)
	for range passes {
		for _, e := range last {
			c, ended := *e, at
			c.ID, c.BegunAt, c.EndedAt = j.next, at, &ended
			j.entries[c.ID] = &c
			j.next++
		}
		at = at.Add(resync)
	}
	j.replaced = keepsRepeats
	return len(j.entries), j.Compact(nil)
}
