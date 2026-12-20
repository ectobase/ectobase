// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"sync"
	"time"
)

// barrierReadTimeout bounds one read of etcd's current revision.
const barrierReadTimeout = 5 * time.Second

// barrier coalesces the barrier's reads of etcd's current revision (cell
// allocation and fencing design §4.20): the callers that wait together
// share one read, and a caller that arrives while a read is in flight joins
// the next one, which starts after it, so no caller is served by a read
// older than its arrival.
type barrier struct {
	mu      sync.Mutex
	next    *round // the read new callers join; it has not started
	reading bool
	reads   uint64 // reads made, for the measurements
}

// round is one read of etcd's current revision.
type round struct {
	done chan struct{}
	rev  uint64
	err  error
}

// Barrier proves the table current for a request (design §4.20, T4): it
// reads etcd's current revision linearizably with current (a quorum read,
// never a progress notification), coalesced with the other callers', then
// waits until progress reaches it, bounded as a resume is (ErrQueueFull
// while too many wait, an error after timeout). It returns the revision.
// A request decided on the table after the barrier sees every revocation a
// quorum read at its arrival would have.
func (t *Table) Barrier(ctx context.Context, current func(context.Context) (uint64, error), timeout time.Duration) (uint64, error) {
	t.m.barrierCalls.Inc()
	r := t.barrier.join(current, t.m.barrierReads.Inc)
	select {
	case <-r.done:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if r.err != nil {
		return 0, r.err
	}
	return r.rev, t.WaitProgressBounded(ctx, r.rev, timeout)
}

// BarrierReads is how many reads the barrier has made.
func (t *Table) BarrierReads() uint64 {
	t.barrier.mu.Lock()
	defer t.barrier.mu.Unlock()
	return t.barrier.reads
}

func (b *barrier) join(current func(context.Context) (uint64, error), counted func()) *round {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.next == nil {
		b.next = &round{done: make(chan struct{})}
	}
	r := b.next
	if !b.reading {
		b.start(current, counted)
	}
	return r
}

// start reads for the round new callers joined; b.mu is held.
func (b *barrier) start(current func(context.Context) (uint64, error), counted func()) {
	r := b.next
	b.next, b.reading = nil, true
	b.reads++
	counted()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), barrierReadTimeout)
		r.rev, r.err = current(ctx)
		cancel()
		close(r.done)
		b.mu.Lock()
		defer b.mu.Unlock()
		b.reading = false
		if b.next != nil {
			b.start(current, counted)
		}
	}()
}
