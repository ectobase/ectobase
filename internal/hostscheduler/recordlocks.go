// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import "sync"

// RecordLocks serializes this process's read-modify-writes of one host's
// allocation record: the instance reconciler's reserve, confirm, NIC grow
// and release, and the record reconciler's pass. Without it, the record
// reconciler's settle confirmed the Reserved entry the instance reconciler
// was confirming too, and one of the two writes failed on the record's
// revision (33 % of record writes in a 50-instance burst, B7.4b.13). A
// writer that waited reads the record again, finds the entry confirmed and
// writes nothing.
//
// It is an optimisation only: every write stays conditional on the
// record's revision and is admitted again by the cell, which is what keeps
// two writers, here or in another process, from over-booking (design
// §4.6). A nil *RecordLocks locks nothing.
type RecordLocks struct {
	mu    sync.Mutex
	locks map[string]*recordLock
}

type recordLock struct {
	sync.Mutex
	users int
}

// Lock locks host's record and returns its unlock.
func (l *RecordLocks) Lock(host string) (unlock func()) {
	if l == nil {
		return func() {}
	}
	l.mu.Lock()
	if l.locks == nil {
		l.locks = map[string]*recordLock{}
	}
	rl := l.locks[host]
	if rl == nil {
		rl = &recordLock{}
		l.locks[host] = rl
	}
	rl.users++
	l.mu.Unlock()
	rl.Lock()
	return func() {
		rl.Unlock()
		l.mu.Lock()
		if rl.users--; rl.users == 0 {
			delete(l.locks, host)
		}
		l.mu.Unlock()
	}
}
