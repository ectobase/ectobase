// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"encoding/json"
	"fmt"

	"github.com/ectobase/ectobase/eri/subject"
)

// records are the durable records of a backend fake, by subject, as a real
// backend stores them: every call reads the record it judges by and writes it
// back, so a Restart loses nothing and a test sees what State keeps.
type records struct {
	stored map[string][]byte
	// writer: the records are subject.LoadWriterRecord's.
	writer bool
	// observe, if set, is told every state that is stored.
	observe func(subj string, st subject.SubjectState)
}

// load returns the record of subj; one that does not exist is empty.
func (r records) load(subj string) (*subject.Record, error) {
	var st *subject.SubjectState
	if b, ok := r.stored[subj]; ok {
		if err := json.Unmarshal(b, &st); err != nil {
			return nil, fmt.Errorf("the record of %s: %w", subj, err)
		}
	}
	if r.writer {
		return subject.LoadWriterRecord(subj, st)
	}
	return subject.LoadRecord(subj, st)
}

// store writes rec as the record of subj. A call that failed never does.
func (r records) store(subj string, rec *subject.Record) error {
	st := rec.State()
	if st == nil {
		delete(r.stored, subj)
		r.tell(subj, subject.SubjectState{})
		return nil
	}
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	r.stored[subj] = b
	r.tell(subj, *st)
	return nil
}

func (r records) tell(subj string, st subject.SubjectState) {
	if r.observe != nil {
		r.observe(subj, st)
	}
}

// state returns the stored state of subj, empty if there is none.
func (r records) state(subj string) subject.SubjectState {
	if rec, err := r.load(subj); err == nil && rec.State() != nil {
		return *rec.State()
	}
	return subject.SubjectState{}
}

// Observe calls see with every state the backend stores of a subject from now
// on, in the order it stores them, so a test misses none: an empty one once
// nothing is left to store. The record of a volume goes with DeleteVolume,
// which see is not told of. see runs inside the call and must not call the
// fake.
func (f *VolumeRuntime) Observe(see func(volumeID string, st subject.SubjectState)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records.observe = see
}

// Observe is VolumeRuntime.Observe, of the subjects "<machine_id>/<interface>".
func (f *NetworkRuntime) Observe(see func(subj string, st subject.SubjectState)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records.observe = see
}
