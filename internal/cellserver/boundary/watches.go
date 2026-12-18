// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"sync"
	"time"
)

// stoppable is an open hypervisor watch.
type stoppable interface{ stop() }

// progressPoll is how often a waiter asks again for a progress
// notification while it waits: etcd answers a request only once its watch
// stream has caught up, and drops it otherwise.
const progressPoll = 50 * time.Millisecond

// Default bounds of a replica (Limits).
const (
	defaultLagBound    = 10 * time.Second
	defaultMaxWaiters  = 1000
	defaultMaxRelists  = 64
	defaultHealthCheck = time.Second
)

// Limits bound a replica's revocation fence and its hypervisor relists.
type Limits struct {
	// LagBound: the revocation watch is unhealthy (and /readyz fails) once
	// it has not reached etcd's linearizable revision within LagBound, or
	// etcd has not answered for that long.
	LagBound time.Duration
	// MaxWaiters bounds the resumes waiting for the revocation watch;
	// beyond it a resume is refused with a retryable 429.
	MaxWaiters int
	// MaxRelists bounds the hypervisor relists (lists, and watch-lists until
	// their initial events end) a replica serves at once; beyond it, 429.
	MaxRelists int
}

func (l Limits) withDefaults() Limits {
	if l.LagBound <= 0 {
		l.LagBound = defaultLagBound
	}
	if l.MaxWaiters <= 0 {
		l.MaxWaiters = defaultMaxWaiters
	}
	if l.MaxRelists <= 0 {
		l.MaxRelists = defaultMaxRelists
	}
	return l
}

// errQueueFull: too many resumes wait for the revocation watch already.
var errQueueFull = errors.New("too many requests wait for the cell's revocation watch")

// Watches are this replica's open hypervisor watches and its revocation
// table (cell-apiserver spec §10a.2, superseded block). The table is built
// from one ordered source only, the etcd history of MachineInstances (the
// revocation watch): an instance leaving host h revokes h at that revision.
//   - progress is the etcd revision the revocation watch has applied: every
//     revocation at or before it is in the table;
//   - revoked holds, per host, the revision of its last revocation;
//   - floor: revocations at or before it are unknown (the revocation watch
//     started, or restarted, there), so nothing resumes from before it.
//
// A watch delivers an event or bookmark at revision x only once progress is
// at least x, and only while its host has no revocation after the watch's
// start; a resume from r is allowed only if its host has no revocation
// after r and r is not below the floor. Every replica applies the same etcd
// history, so a replica that has caught up answers as any other would.
type Watches struct {
	limits Limits

	mu       sync.Mutex
	synced   bool
	running  bool
	health   error
	progress uint64
	floor    uint64
	revoked  map[string]uint64
	open     map[string]map[stoppable]struct{}
	advanced chan struct{}      // closed and replaced on every advance of progress
	waiting  map[*waiter]uint64 // the revision each waiter waits for
	resumes  int                // resumes among the waiters
	relists  chan struct{}      // a slot per relist in flight
	kick     chan struct{}      // asks the revocation watch for a progress notification
}

type waiter struct{}

// NewWatches returns an empty, unsynced registry with limits (zero values
// take the defaults).
func NewWatches(limits ...Limits) *Watches {
	var l Limits
	if len(limits) > 0 {
		l = limits[0]
	}
	l = l.withDefaults()
	return &Watches{
		limits:   l,
		revoked:  map[string]uint64{},
		open:     map[string]map[stoppable]struct{}{},
		advanced: make(chan struct{}),
		waiting:  map[*waiter]uint64{},
		relists:  make(chan struct{}, l.MaxRelists),
		kick:     make(chan struct{}, 1),
	}
}

// SetSynced records that the revocation watch has synced.
func (w *Watches) SetSynced() { w.mu.Lock(); w.synced = true; w.mu.Unlock() }

// Synced reports whether the revocation watch has synced.
func (w *Watches) Synced() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.synced }

// SetRunning records whether the revocation watch is running (between a
// list and the end of its watch).
func (w *Watches) SetRunning(running bool) { w.mu.Lock(); w.running = running; w.mu.Unlock() }

// SetHealth records the revocation watch's health check: nil, or why it is
// behind etcd or cut off from it.
func (w *Watches) SetHealth(err error) { w.mu.Lock(); w.health = err; w.mu.Unlock() }

// Healthy is nil while the revocation watch has synced and keeps up with
// etcd: a replica serves hypervisor watches only then (fail closed).
func (w *Watches) Healthy() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case !w.synced:
		return errors.New("the cell's revocation watch has not synced")
	case !w.running:
		return errors.New("the cell's revocation watch is restarting")
	case w.health != nil:
		return w.health
	}
	return nil
}

// Kicks are the requests for a progress notification (see WaitProgress);
// the revocation watch serves them, one at a time: however many waiters
// wait, a replica has at most one request pending.
func (w *Watches) Kicks() <-chan struct{} { return w.kick }

// AcquireRelist takes a relist slot, or returns false if MaxRelists relists
// are in flight; ReleaseRelist gives it back.
func (w *Watches) AcquireRelist() bool {
	select {
	case w.relists <- struct{}{}:
		return true
	default:
		return false
	}
}

// ReleaseRelist gives back a slot AcquireRelist took.
func (w *Watches) ReleaseRelist() { <-w.relists }

func (w *Watches) add(host string, s stoppable) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.open[host] == nil {
		w.open[host] = map[stoppable]struct{}{}
	}
	w.open[host][s] = struct{}{}
	openWatches.Inc()
}

func (w *Watches) remove(host string, s stoppable) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.open[host][s]; ok {
		openWatches.Dec()
	}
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
	openWatches.Add(-float64(len(ws)))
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
		openWatches.Add(-float64(len(ws)))
		for s := range ws {
			s.stop()
		}
	}
}

// Advance records that the revocation watch has applied every revision up
// to rv, and releases every waiter waiting for rv or less at once.
func (w *Watches) Advance(rv uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if rv <= w.progress {
		return
	}
	w.progress = rv
	released := 0
	for _, target := range w.waiting {
		if target <= rv {
			released++
		}
	}
	progressAdvances.Inc()
	releasedPerAdvance.Observe(float64(released))
	close(w.advanced)
	w.advanced = make(chan struct{})
}

// Advanced is closed at the next advance of progress.
func (w *Watches) Advanced() <-chan struct{} { w.mu.Lock(); defer w.mu.Unlock(); return w.advanced }

// Progress is the revision the revocation watch has applied.
func (w *Watches) Progress() uint64 { w.mu.Lock(); defer w.mu.Unlock(); return w.progress }

// WaitProgress waits until progress is at least rv, asking the revocation
// watch for progress notifications meanwhile. It fails when ctx ends (a
// request the client abandoned) or timeout passes.
func (w *Watches) WaitProgress(ctx context.Context, rv uint64, timeout time.Duration) error {
	return w.wait(ctx, rv, timeout, false)
}

// WaitProgressBounded is WaitProgress for a resume: it fails at once with
// errQueueFull while MaxWaiters resumes wait already.
func (w *Watches) WaitProgressBounded(ctx context.Context, rv uint64, timeout time.Duration) error {
	return w.wait(ctx, rv, timeout, true)
}

func (w *Watches) wait(ctx context.Context, rv uint64, timeout time.Duration, resume bool) error {
	w.mu.Lock()
	if w.progress >= rv {
		w.mu.Unlock()
		return nil
	}
	if resume && w.resumes >= w.limits.MaxWaiters {
		w.mu.Unlock()
		return errQueueFull
	}
	me := &waiter{}
	w.waiting[me] = rv
	if resume {
		w.resumes++
	}
	w.mu.Unlock()
	blockedWatchers.Inc()
	start := time.Now()
	defer func() {
		progressWait.Observe(time.Since(start).Seconds())
		blockedWatchers.Dec()
		w.mu.Lock()
		delete(w.waiting, me)
		if resume {
			w.resumes--
		}
		w.mu.Unlock()
	}()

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

// Decision is a resume's answer from the revocation table.
type Decision int

const (
	// Resume: no revocation since.
	Resume Decision = iota
	// Revoked: the host lost authority since (410).
	Revoked
	// BelowFloor: the table does not reach back that far (410).
	BelowFloor
)

// Decide decides a resume of host from revision rv; callers wait for the
// revocation watch to reach etcd's current revision first.
func (w *Watches) Decide(host string, rv uint64) Decision {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case rv < w.floor:
		return BelowFloor
	case w.revoked[host] > rv:
		return Revoked
	}
	return Resume
}

// RevokedSince reports whether host may have lost authority after
// revision rv: a revocation after rv, or rv below the floor.
func (w *Watches) RevokedSince(host string, rv uint64) bool { return w.Decide(host, rv) != Resume }
