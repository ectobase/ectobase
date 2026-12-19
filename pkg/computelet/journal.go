// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/util/uuid"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// DefaultJournalDir is the migration journal's directory (see Journal).
const DefaultJournalDir = "/run/ectobase/journal"

// JournalOp is a runtime call the journal records.
type JournalOp string

const (
	JournalMigrate         JournalOp = "Migrate"
	JournalCancelMigration JournalOp = "CancelMigration"
)

// JournalState is what the journal knows of a call's outcome.
type JournalState string

const (
	// JournalPending: the call is issued, its outcome not known yet.
	JournalPending JournalState = "Pending"
	// JournalUncertain: the call may have taken effect, and no answer said
	// how: it was not answered, or it was issued by an earlier session of
	// the computelet, which ended before the answer.
	JournalUncertain JournalState = "Uncertain"
	// JournalCompleted: the call was answered; Phase is the attempt's phase
	// it answered.
	JournalCompleted JournalState = "Completed"
	// JournalFailed: the call was refused, definitely.
	JournalFailed JournalState = "Failed"
)

// JournalEntry is one call of an attempt.
type JournalEntry struct {
	State JournalState `json:"state"`
	// Phase is the ERI MigrationPhase name the call answered, if any.
	Phase   string `json:"phase,omitempty"`
	Message string `json:"message,omitempty"`
	// Session is the computelet session that issued the call: a Pending
	// entry of another session reads back Uncertain.
	Session string `json:"session"`
}

// JournalRecord is one migration attempt as the journal records it: the
// source machine and endpoint it is bound to, and its last Migrate and
// CancelMigration.
type JournalRecord struct {
	AttemptID      string                     `json:"attemptID"`
	MachineID      string                     `json:"machineID"`
	MachineUID     string                     `json:"machineUID"`
	Epoch          int64                      `json:"epoch"`
	TargetEndpoint string                     `json:"targetEndpoint"`
	Ops            map[JournalOp]JournalEntry `json:"ops"`
}

// Journal records the migration calls the computelet issues to its
// MachineRuntime ([af] §4.22.1, §4.19): each Migrate and CancelMigration is
// recorded as an intent, made durable (fsynced) before the call, and its
// outcome after it, keyed by the attempt id. A call whose answer never came
// stays uncertain: once the computelet restarts it reads back Uncertain, not
// as a call that did not happen. A record goes when its source machine is
// deleted (Forget).
//
// It keeps one file per attempt in its directory; without one (tests) it
// keeps them in memory.
type Journal struct {
	dir     string
	session string

	mu  sync.Mutex
	mem map[string]JournalRecord
}

// OpenJournal opens the journal in dir, creating it; "" keeps the journal
// in memory.
func OpenJournal(dir string) (*Journal, error) {
	j := &Journal{dir: dir, session: string(uuid.NewUUID()), mem: map[string]JournalRecord{}}
	if dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("creating the journal directory: %w", err)
		}
	}
	return j, nil
}

// Begin records that op of attempt, of the source machine ref to endpoint,
// is about to be issued, durably, before it is. An attempt is bound to its
// machine and endpoint: naming it with others is an error.
func (j *Journal) Begin(op JournalOp, attempt string, ref *machinev1alpha1.MachineRef, endpoint string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	rec, ok, err := j.read(attempt)
	if err != nil {
		return err
	}
	if !ok {
		rec = JournalRecord{AttemptID: attempt, MachineID: ref.GetId(), MachineUID: ref.GetMachineId(), Epoch: ref.GetEpoch(), TargetEndpoint: endpoint}
	}
	if rec.MachineID != ref.GetId() || rec.MachineUID != ref.GetMachineId() || rec.Epoch != ref.GetEpoch() || rec.TargetEndpoint != endpoint {
		return fmt.Errorf("%w: the journal binds attempt %s to machine %s (epoch %d) and endpoint %s", ErrInvalid, attempt, rec.MachineID, rec.Epoch, rec.TargetEndpoint)
	}
	if rec.Ops == nil {
		rec.Ops = map[JournalOp]JournalEntry{}
	}
	rec.Ops[op] = JournalEntry{State: JournalPending, Session: j.session}
	return j.write(rec)
}

// End records op's outcome for attempt: the state, and the phase it
// answered (MIGRATION_PHASE_UNSPECIFIED: none).
func (j *Journal) End(op JournalOp, attempt string, state JournalState, phase machinev1alpha1.MigrationPhase, message string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	rec, ok, err := j.read(attempt)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("the journal has no record of attempt %s", attempt)
	}
	e := JournalEntry{State: state, Message: message, Session: j.session}
	if phase != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED {
		e.Phase = phase.String()
	}
	rec.Ops[op] = e
	return j.write(rec)
}

// Get returns attempt's record, with a Pending entry of an earlier session
// as Uncertain.
func (j *Journal) Get(attempt string) (JournalRecord, bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	rec, ok, err := j.read(attempt)
	if err != nil || !ok {
		return rec, ok, err
	}
	for op, e := range rec.Ops {
		if e.State == JournalPending && e.Session != j.session {
			e.State = JournalUncertain
			rec.Ops[op] = e
		}
	}
	return rec, true, nil
}

// Forget removes the records of the attempts of source machine id: its
// epoch is retired, and no call names them again.
func (j *Journal) Forget(id string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dir == "" {
		for attempt, rec := range j.mem {
			if rec.MachineID == id {
				delete(j.mem, attempt)
			}
		}
		return nil
	}
	entries, err := os.ReadDir(j.dir)
	if err != nil {
		return fmt.Errorf("reading the journal: %w", err)
	}
	removed := false
	for _, de := range entries {
		attempt, ok := strings.CutSuffix(de.Name(), ".json")
		if !ok {
			continue
		}
		rec, ok, err := j.read(attempt)
		if err != nil {
			return err
		}
		if ok && rec.MachineID == id {
			if err := os.Remove(filepath.Join(j.dir, de.Name())); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("removing journal record %s: %w", attempt, err)
			}
			removed = true
		}
	}
	if removed {
		return syncDir(j.dir)
	}
	return nil
}

// read returns attempt's record as stored. The caller holds j.mu.
func (j *Journal) read(attempt string) (JournalRecord, bool, error) {
	if j.dir == "" {
		rec, ok := j.mem[attempt]
		return cloneRecord(rec), ok, nil
	}
	if err := checkAttempt(attempt); err != nil {
		return JournalRecord{}, false, err
	}
	b, err := os.ReadFile(j.path(attempt))
	if errors.Is(err, fs.ErrNotExist) {
		return JournalRecord{}, false, nil
	}
	if err != nil {
		return JournalRecord{}, false, fmt.Errorf("reading journal record %s: %w", attempt, err)
	}
	var rec JournalRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return JournalRecord{}, false, fmt.Errorf("journal record %s is corrupt: %w", attempt, err)
	}
	return rec, true, nil
}

// write stores rec durably: a temporary file, fsynced, renamed over the
// record, and the directory fsynced. The caller holds j.mu.
func (j *Journal) write(rec JournalRecord) error {
	if j.dir == "" {
		j.mem[rec.AttemptID] = cloneRecord(rec)
		return nil
	}
	if err := checkAttempt(rec.AttemptID); err != nil {
		return err
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(j.dir, ".record-*")
	if err != nil {
		return fmt.Errorf("writing journal record %s: %w", rec.AttemptID, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("writing journal record %s: %w", rec.AttemptID, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("syncing journal record %s: %w", rec.AttemptID, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("writing journal record %s: %w", rec.AttemptID, err)
	}
	if err := os.Rename(tmp.Name(), j.path(rec.AttemptID)); err != nil {
		return fmt.Errorf("writing journal record %s: %w", rec.AttemptID, err)
	}
	return syncDir(j.dir)
}

// path is attempt's record file.
func (j *Journal) path(attempt string) string {
	return filepath.Join(j.dir, attempt+".json")
}

// checkAttempt refuses an attempt id that is no plain file name: the API
// validates them (letters, digits and dashes).
func checkAttempt(attempt string) error {
	if attempt == "" || strings.ContainsAny(attempt, `/\.`) {
		return fmt.Errorf("%w: attempt id %q", ErrInvalid, attempt)
	}
	return nil
}

// cloneRecord copies rec, its map included.
func cloneRecord(rec JournalRecord) JournalRecord {
	if rec.Ops != nil {
		ops := make(map[JournalOp]JournalEntry, len(rec.Ops))
		for k, v := range rec.Ops {
			ops[k] = v
		}
		rec.Ops = ops
	}
	return rec
}

// syncDir fsyncs the directory dir, so a rename or removal in it is durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("syncing %s: %w", dir, err)
	}
	return nil
}
