// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"sync"
	"time"
)

// stoppable is an open hypervisor watch.
type stoppable interface{ stop() }

// progressPoll is how often a waiter asks again for a progress
// notification while it waits: etcd answers a request only once its watch
// stream has caught up, and drops it otherwise.
const progressPoll = 50 * time.Millisecond

// Watches are this replica's open hypervisor watches and its revocation
// table (cell-apiserver spec §10a.2, superseded block):
//   - progress is the etcd revision the revocation watch has applied: every
//     revocation at or before it is in the table;
//   - revoked holds, per host, the revision of its last revocation (an
//     instance unbound from it, or an event withheld from it);
//   - floor: revocations at or before it are unknown (the revocation watch
//     started, or restarted, there), so nothing resumes from before it.
//
// A watch delivers an event or bookmark at revision x only once progress is
// at least x, and only while its host has no revocation after the watch's
// start; a resume from r is allowed only if its host has no revocation
// after r. Every replica applies the same etcd history, so a replica that
// has caught up answers as any other would.
type Watches struct {
	mu       sync.Mutex
	synced   bool
	progress uint64
	floor    uint64
	revoked  map[string]uint64
	open     map[string]map[stoppable]struct{}
	advanced chan struct{} // closed and replaced on every advance of progress
	kick     chan struct{} // asks the revocation watch for a progress notification
}

// NewWatches returns an empty, unsynced registry.
func NewWatches() *Watches {
	return &Watches{
		revoked:  map[string]uint64{},
		open:     map[string]map[stoppable]struct{}{},
		advanced: make(chan struct{}),
		kick:     make(chan struct{}, 1),
	}
}

// SetSynced records that the revocation watch has synced.
func (w *Watches) SetSynced() { w.mu.Lock(); w.synced = true; w.mu.Unlock() }

// Synced reports whether the revocation watch has synced.
func (w *Watches) Synced() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.synced }

// Kicks are the requests for a progress notification (see WaitProgress);
// the revocation watch serves them.
func (w *Watches) Kicks() <-chan struct{} { return w.kick }

func (w *Watches) add(host string, s stoppable) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.open[host] == nil {
		w.open[host] = map[stoppable]struct{}{}
	}
	w.open[host][s] = struct{}{}
}

func (w *Watches) remove(host string, s stoppable) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.open[host], s)
	if len(w.open[host]) == 0 {
		delete(w.open, host)
	}
}

// registered reports whether s is still open: a revoked watch delivers
// nothing more.
func (w *Watches) registered(host string, s stoppable) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.open[host][s]
	return ok
}

// Revoke records that host lost authority at revision rv and ends every
// open watch of host. Its clients resume, and a resume from before rv is
// answered 410: they relist, and the relist no longer contains what host
// lost.
func (w *Watches) Revoke(host string, rv uint64) {
	w.mu.Lock()
	if rv > w.revoked[host] {
		w.revoked[host] = rv
	}
	ws := w.open[host]
	delete(w.open, host)
	w.mu.Unlock()
	for s := range ws {
		s.stop()
	}
}

// RevokeAll records that every revocation at or before rv is unknown (the
// revocation watch (re)started there) and ends every open watch.
func (w *Watches) RevokeAll(rv uint64) {
	w.mu.Lock()
	if rv > w.floor {
		w.floor = rv
	}
	open := w.open
	w.open = map[string]map[stoppable]struct{}{}
	w.mu.Unlock()
	for _, ws := range open {
		for s := range ws {
			s.stop()
		}
	}
}

// Advance records that the revocation watch has applied every revision up
// to rv.
func (w *Watches) Advance(rv uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if rv <= w.progress {
		return
	}
	w.progress = rv
	close(w.advanced)
	w.advanced = make(chan struct{})
}

// Progress is the revision the revocation watch has applied.
func (w *Watches) Progress() uint64 { w.mu.Lock(); defer w.mu.Unlock(); return w.progress }

// WaitProgress waits until progress is at least rv, asking the revocation
// watch for progress notifications meanwhile. It fails when ctx ends or
// timeout passes.
func (w *Watches) WaitProgress(ctx context.Context, rv uint64, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	poll := time.NewTicker(progressPoll)
	defer poll.Stop()
	for {
		w.mu.Lock()
		if w.progress >= rv {
			w.mu.Unlock()
			return nil
		}
		advanced := w.advanced
		w.mu.Unlock()
		select {
		case w.kick <- struct{}{}:
		default:
		}
		select {
		case <-advanced:
		case <-poll.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// RevokedSince reports whether host may have lost authority after
// revision rv: a revocation after rv, or rv below the floor.
func (w *Watches) RevokedSince(host string, rv uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return rv < w.floor || w.revoked[host] > rv
}
