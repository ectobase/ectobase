// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestRecordLocks: writers of one host's record take turns; writers of
// different hosts do not wait for each other; a nil RecordLocks locks
// nothing; nothing is kept once no one holds or waits.
func TestRecordLocks(t *testing.T) {
	var l RecordLocks
	var inside, most atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			unlock := l.Lock("h1")
			defer unlock()
			n := inside.Add(1)
			for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
			}
			time.Sleep(time.Millisecond)
			inside.Add(-1)
		})
	}
	wg.Wait()
	if most.Load() != 1 {
		t.Errorf("%d writers of one record at once", most.Load())
	}

	unlock := l.Lock("h1")
	done := make(chan struct{})
	go func() { l.Lock("h2")(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("another host's record waited")
	}
	unlock()
	if len(l.locks) != 0 {
		t.Errorf("kept %d locks", len(l.locks))
	}

	var none *RecordLocks
	none.Lock("h1")()
	none.Lock("h1")()
}
