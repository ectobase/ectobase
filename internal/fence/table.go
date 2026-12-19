// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"sync"
	"time"
)

// stoppable is an open fenced watch (Watch): stop ends it, counted under
// reason; from is the revision its client's view starts from.
type stoppable interface {
	stop(reason string)
	from() uint64
}

// progressPoll is how often a waiter asks again for a progress
// notification while it waits: etcd answers a request only once its watch
// stream has caught up, and drops it otherwise.
const progressPoll = 50 * time.Millisecond

// Default bounds of a replica (Limits).
const (
	defaultLagBound          = 10 * time.Second
	defaultMaxWaiters        = 1000
	defaultMaxRelists        = 64
	defaultMaxRelistsPerHost = 8
	defaultMaxWatchesPerHost = 8
	defaultHealthCheck       = time.Second
)

// Limits bound a replica's revocation fence and its subjects' requests. A
// standalone cell runs without API priority and fairness, so these are its
// only bounds on what one subject, or all of them, can make it do.
type Limits struct {
	// LagBound: the revocation watch is unhealthy (and /readyz fails) once
	// it has not reached etcd's linearizable revision within LagBound, or
	// etcd has not answered for that long. A replica unhealthy for longer
	// than LagBound is degraded (SetDegraded).
	LagBound time.Duration
	// MaxWaiters bounds the requests waiting for the revocation watch:
	// resumes and the fence waits of open watches together. Beyond it a
	// resume, and any new hypervisor watch, is refused with a retryable 429.
	MaxWaiters int
	// MaxRelists bounds the hypervisor relists a replica serves at once:
	// lists, watch-lists until their initial events end, and watches from
	// resourceVersion "" or "0" until their initial events are through.
	// Beyond it, 429.
	MaxRelists int
	// MaxRelistsPerHost is one subject's share of MaxRelists; beyond it, 429.
	MaxRelistsPerHost int
	// MaxWatchesPerHost bounds one subject's open watches of one resource;
	// beyond it, 429.
	MaxWatchesPerHost int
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
	if l.MaxRelistsPerHost <= 0 {
		l.MaxRelistsPerHost = min(defaultMaxRelistsPerHost, l.MaxRelists)
	}
	if l.MaxWatchesPerHost <= 0 {
		l.MaxWatchesPerHost = defaultMaxWatchesPerHost
	}
	return l
}

// Refusal is a bound's answer: a retryable 429 with Msg, counted under
// Reason (Metrics.Refused).
type Refusal struct{ Reason, Msg string }

func (r *Refusal) Error() string { return r.Msg }

var (
	// ErrQueueFull: MaxWaiters requests wait for the revocation watch.
	ErrQueueFull = &Refusal{RefusedQueue, "too many requests wait for the revocation watch"}
	// errRelists: the replica serves MaxRelists relists.
	errRelists = &Refusal{RefusedRelists, "too many relists in flight"}
	// errSubjectRelists: the subject has its share of relists in flight.
	errSubjectRelists = &Refusal{RefusedSubjectRelists, "too many relists in flight for this subject"}
	// errSubjectWatches: the subject has MaxWatchesPerHost watches of the resource open.
	errSubjectWatches = &Refusal{RefusedSubjectWatches, "too many open watches of this resource for this subject"}
)

// subjectResource keys a subject's open watches of one resource.
type subjectResource struct {
	subject  string
	resource string
}

// Table is this replica's open fenced watches and its revocation table
// (cell-apiserver spec §10a.2, superseded block). The table is built from
// ordered etcd histories only (the revocation watch, a Follower and its
// Sources; the cell's: an instance leaving host h revokes h at that
// revision):
//   - progress is the etcd revision the revocation watch has applied: every
//     revocation at or before it is in the table;
//   - revoked holds, per subject, the revision of its last revocation;
//   - floor: revocations at or before it are unknown (the revocation watch
//     listed there: at its start, or after a compaction), so nothing
//     resumes from before it.
//
// A watch delivers an event or bookmark at revision x only once progress is
// at least x, and only while its subject has no revocation after the watch's
// start; a resume from r is allowed only if its subject has no revocation
// after r and r is not below the floor. Every replica applies the same etcd
// history, so a replica that has caught up answers as any other would.
type Table struct {
	limits Limits
	m      *Metrics

	mu             sync.Mutex
	synced         bool
	running        bool
	health         error
	degraded       bool
	progress       uint64
	floor          uint64
	revoked        map[string]uint64
	open           map[string]map[stoppable]struct{}
	advanced       chan struct{}           // closed and replaced on every advance of progress
	waiting        map[*waiter]uint64      // the revision each waiter waits for
	relists        int                     // relists in flight
	subjectRelists map[string]int          // relists in flight per subject
	subjectWatches map[subjectResource]int // open watches per subject and resource
	kick           chan struct{}           // asks the revocation watch for a progress notification
	barrier        barrier                 // coalesces the barrier's reads (Barrier)
}

// waiter keys one waiter in Table.waiting. It is not zero-size: pointers to
// distinct zero-size values may be equal, and two waiters would share a key.
type waiter struct{ _ byte }

// NewTable returns an empty, unsynced table counting into m, with limits
// (zero values take the defaults).
func NewTable(m *Metrics, limits ...Limits) *Table {
	var l Limits
	if len(limits) > 0 {
		l = limits[0]
	}
	l = l.withDefaults()
	return &Table{
		limits:         l,
		m:              m,
		revoked:        map[string]uint64{},
		open:           map[string]map[stoppable]struct{}{},
		advanced:       make(chan struct{}),
		waiting:        map[*waiter]uint64{},
		subjectRelists: map[string]int{},
		subjectWatches: map[subjectResource]int{},
		kick:           make(chan struct{}, 1),
	}
}

// SetSynced records that the revocation watch has synced.
func (t *Table) SetSynced() { t.mu.Lock(); t.synced = true; t.mu.Unlock() }

// Synced reports whether the revocation watch has synced.
func (t *Table) Synced() bool { t.mu.Lock(); defer t.mu.Unlock(); return t.synced }

// SetRunning records whether the revocation watch is running (between a
// list or a re-watch and the end of its watch).
func (t *Table) SetRunning(running bool) { t.mu.Lock(); t.running = running; t.mu.Unlock() }

// SetHealth records the revocation watch's health check: nil, or why it is
// behind etcd or cut off from it.
func (t *Table) SetHealth(err error) { t.mu.Lock(); t.health = err; t.mu.Unlock() }

// Healthy is nil while the revocation watch has synced and keeps up with
// etcd: a replica serves hypervisor watches and lists only then (fail
// closed). The error is for the server's log, not for clients.
func (t *Table) Healthy() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case !t.synced:
		return errors.New("the revocation watch has not synced")
	case !t.running:
		return errors.New("the revocation watch is restarting")
	case t.health != nil:
		return t.health
	}
	return nil
}

// SetDegraded records whether the replica has been unhealthy for longer
// than its lag bound. On becoming degraded it ends every open hypervisor
// watch; while it stays degraded every hypervisor response closes its
// connection (Boundary.WithConnectionClose). So the subjects' clients
// reconnect, through the Service, to a healthy replica instead of
// retrying on this one.
func (t *Table) SetDegraded(degraded bool) {
	t.mu.Lock()
	was := t.degraded
	t.degraded = degraded
	t.mu.Unlock()
	if degraded && !was {
		t.endAll(closeUnready)
	}
}

// Degraded reports whether the replica has been unhealthy for longer than
// its lag bound (SetDegraded).
func (t *Table) Degraded() bool { t.mu.Lock(); defer t.mu.Unlock(); return t.degraded }

// Kicks are the requests for a progress notification (see WaitProgress);
// the revocation watch serves them, one at a time: however many waiters
// wait, a replica has at most one request pending.
func (t *Table) Kicks() <-chan struct{} { return t.kick }

// AcquireRelist takes one of subject's relist slots, or refuses: MaxRelists
// relists are in flight, or subject's share of them (MaxRelistsPerHost).
// ReleaseRelist gives it back.
func (t *Table) AcquireRelist(subject string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.relists >= t.limits.MaxRelists:
		return errRelists
	case t.subjectRelists[subject] >= t.limits.MaxRelistsPerHost:
		return errSubjectRelists
	}
	t.relists++
	t.subjectRelists[subject]++
	return nil
}

// ReleaseRelist gives back a slot AcquireRelist took for subject.
func (t *Table) ReleaseRelist(subject string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.relists--
	if t.subjectRelists[subject]--; t.subjectRelists[subject] <= 0 {
		delete(t.subjectRelists, subject)
	}
}

// AcquireWatch takes a slot for a new watch of subject on resource k, or
// refuses: MaxWaiters requests wait for the revocation watch (the fence
// waits of open watches included: a new watch would only add to them), or
// subject has MaxWatchesPerHost watches of k open. ReleaseWatch gives it back.
func (t *Table) AcquireWatch(subject string, resource string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case len(t.waiting) >= t.limits.MaxWaiters:
		return ErrQueueFull
	case t.subjectWatches[subjectResource{subject, resource}] >= t.limits.MaxWatchesPerHost:
		return errSubjectWatches
	}
	t.subjectWatches[subjectResource{subject, resource}]++
	return nil
}

// ReleaseWatch gives back a slot AcquireWatch took.
func (t *Table) ReleaseWatch(subject string, resource string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := subjectResource{subject, resource}
	if t.subjectWatches[key]--; t.subjectWatches[key] <= 0 {
		delete(t.subjectWatches, key)
	}
}

func (t *Table) add(subject string, s stoppable) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open[subject] == nil {
		t.open[subject] = map[stoppable]struct{}{}
	}
	t.open[subject][s] = struct{}{}
	t.m.openWatches.Inc()
}

func (t *Table) remove(subject string, s stoppable) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.open[subject][s]; ok {
		t.m.openWatches.Dec()
	}
	delete(t.open[subject], s)
	if len(t.open[subject]) == 0 {
		delete(t.open, subject)
	}
}

// registered reports whether s is still open: a revoked watch delivers
// nothing more.
func (t *Table) registered(subject string, s stoppable) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.open[subject][s]
	return ok
}

// Revoke records that subject lost authority at revision rv and ends every
// open watch of subject whose view starts before rv. Its clients resume, and a
// resume from before rv is answered 410: they relist, and the relist no
// longer contains what subject lost. A watch that starts at rv or later (a
// watch-list a late replica opened after the change) already shows the
// change: it stays open.
func (t *Table) Revoke(subject string, rv uint64) {
	t.mu.Lock()
	if rv > t.revoked[subject] {
		t.revoked[subject] = rv
	}
	var ended []stoppable
	for s := range t.open[subject] {
		if s.from() < rv {
			ended = append(ended, s)
			delete(t.open[subject], s)
		}
	}
	if len(t.open[subject]) == 0 {
		delete(t.open, subject)
	}
	t.m.openWatches.Add(-float64(len(ended)))
	t.mu.Unlock()
	for _, s := range ended {
		s.stop(closeRevocation)
	}
}

// RevokeAll records that every revocation at or before rv is unknown (the
// revocation watch listed there) and ends every open watch.
func (t *Table) RevokeAll(rv uint64) {
	t.mu.Lock()
	if rv > t.floor {
		t.floor = rv
	}
	t.mu.Unlock()
	t.endAll(closeRevocation)
}

// endAll ends every open watch, counted under reason.
func (t *Table) endAll(reason string) {
	t.mu.Lock()
	open := t.open
	t.open = map[string]map[stoppable]struct{}{}
	t.mu.Unlock()
	for _, ws := range open {
		t.m.openWatches.Add(-float64(len(ws)))
		for s := range ws {
			s.stop(reason)
		}
	}
}

// Advance records that the revocation watch has applied every revision up
// to rv, and releases every waiter waiting for rv or less at once.
func (t *Table) Advance(rv uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if rv <= t.progress {
		return
	}
	t.progress = rv
	released := 0
	for _, target := range t.waiting {
		if target <= rv {
			released++
		}
	}
	t.m.progressAdvances.Inc()
	t.m.releasedPerAdvance.Observe(float64(released))
	close(t.advanced)
	t.advanced = make(chan struct{})
}

// Advanced is closed at the next advance of progress.
func (t *Table) Advanced() <-chan struct{} { t.mu.Lock(); defer t.mu.Unlock(); return t.advanced }

// Progress is the revision the revocation watch has applied.
func (t *Table) Progress() uint64 { t.mu.Lock(); defer t.mu.Unlock(); return t.progress }

// WaitProgress waits until progress is at least rv, asking the revocation
// watch for progress notifications meanwhile. It fails when ctx ends (a
// request the client abandoned) or timeout passes. Every waiter counts
// toward MaxWaiters; this one is never refused (an open watch's fence).
func (t *Table) WaitProgress(ctx context.Context, rv uint64, timeout time.Duration) error {
	return t.wait(ctx, rv, timeout, false)
}

// WaitProgressBounded is WaitProgress for a resume: it fails at once with
// ErrQueueFull while MaxWaiters requests wait already, the fence waits of
// open watches included.
func (t *Table) WaitProgressBounded(ctx context.Context, rv uint64, timeout time.Duration) error {
	return t.wait(ctx, rv, timeout, true)
}

func (t *Table) wait(ctx context.Context, rv uint64, timeout time.Duration, bounded bool) error {
	t.mu.Lock()
	if t.progress >= rv {
		t.mu.Unlock()
		return nil
	}
	if bounded && len(t.waiting) >= t.limits.MaxWaiters {
		t.mu.Unlock()
		return ErrQueueFull
	}
	me := &waiter{}
	t.waiting[me] = rv
	t.mu.Unlock()
	t.m.blockedWatchers.Inc()
	start := time.Now()
	defer func() {
		t.m.progressWait.Observe(time.Since(start).Seconds())
		t.m.blockedWatchers.Dec()
		t.mu.Lock()
		delete(t.waiting, me)
		t.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	poll := time.NewTicker(progressPoll)
	defer poll.Stop()
	for {
		t.mu.Lock()
		if t.progress >= rv {
			t.mu.Unlock()
			return nil
		}
		advanced := t.advanced
		t.mu.Unlock()
		select {
		case t.kick <- struct{}{}:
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
	// Revoked: the subject lost authority since (410).
	Revoked
	// BelowFloor: the table does not reach back that far (410).
	BelowFloor
	// Future: a resume from after etcd's current revision (410). No client
	// saw that revision (the barrier's read is linearizable), and the
	// decision is on state at the current revision: a revocation between
	// the two would neither be in it nor end a watch whose view starts
	// later (Revoke ends the watches from before the revocation).
	Future
)

// DecideResume decides a resume of subject from revision rv once the
// revocation watch has applied current, etcd's current revision read
// linearizably: Future for an rv after current, otherwise Decide.
func (t *Table) DecideResume(subject string, rv, current uint64) Decision {
	if rv > current {
		return Future
	}
	return t.Decide(subject, rv)
}

// Decide decides a resume of subject from revision rv; callers wait for the
// revocation watch to reach etcd's current revision first.
func (t *Table) Decide(subject string, rv uint64) Decision {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case rv < t.floor:
		return BelowFloor
	case t.revoked[subject] > rv:
		return Revoked
	}
	return Resume
}

// RevokedSince reports whether subject may have lost authority after
// revision rv: a revocation after rv, or rv below the floor.
func (t *Table) RevokedSince(subject string, rv uint64) bool { return t.Decide(subject, rv) != Resume }
