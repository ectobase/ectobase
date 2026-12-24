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
	if err := j.Compact(); err != nil {
		t.Fatal(err)
	}
	return dir, j
}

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
			compact := took(func() { err = j.Compact() })
			if err != nil {
				t.Fatal(err)
			}
			attach, stage, _ := passKeys(0)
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
			t.Logf("entries %d, file %.1f MB (%d bytes each), heap %.1f MB (%d bytes each), load %v, compact %v, StagedBy %v, one repeated Attach %v, one Detach %v (closes %d open entries)",
				entries, float64(st.Size())/1e6, st.Size()/int64(entries), float64(held)/1e6, held/uint64(entries), load, compact, staged, call, release, open)
		})
	}
}

// TestMeasureJournalRetention: what is left of a machine that has run for 30 days,
// three weeks after the retention of closed entries first applied.
func TestMeasureJournalRetention(t *testing.T) {
	if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
		t.Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
	}
	const passes, resync = 30 * 24, time.Hour // an hour apart, to keep it small
	_, j := aged(t, 1, passes, resync)
	left := map[JournalOp]int{}
	for _, e := range j.entries {
		left[e.Op]++
	}
	t.Logf("of %d calls of each kind over 30 days, a compaction keeps: %v", passes, left)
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
	return len(j.entries), j.Compact()
}
