// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
)

// readTimeout bounds a shared read: it runs detached from the request that
// started it, which may end while others wait for it.
const readTimeout = 10 * time.Second

// Reads coalesces the reads of concurrent watch events by namespace/name
// (the cell's: their owner instances). A read is a linearizable etcd read,
// so its answer is the object's state at some revision at or after the
// moment it started. An event at revision x may take the answer of a read
// in flight only if that read started once the table's progress was at
// least x: progress x means etcd had committed x, so the read's revision is
// at least x, as a read of its own would be. Otherwise it starts a read of
// its own, which later events of up to the progress at its start may share.
// A finished read is never reused: only reads in flight are shared.
type Reads struct {
	m       *Metrics
	mu      sync.Mutex
	flights map[string]*flight
}

type flight struct {
	from uint64 // the table's progress when the read started
	done chan struct{}
	obj  runtime.Object
	err  error // set before done closes: a read that panicked fails its sharers
}

// NewReads returns coalesced reads counting into m.
func NewReads(m *Metrics) *Reads { return &Reads{m: m} }

// Get returns namespace/name for an event at revision rv: shared from a
// read in flight that started at progress rv or later, or read now by
// read. progress is the table's progress (callers have waited for it to
// reach rv).
func (o *Reads) Get(ctx context.Context, namespace, name string, rv uint64, progress func() uint64,
	read func(ctx context.Context, namespace, name string) (runtime.Object, error)) (runtime.Object, error) {
	key := namespace + "/" + name
	o.mu.Lock()
	if f := o.flights[key]; f != nil && f.from >= rv {
		o.mu.Unlock()
		o.m.ownerLookups.WithLabelValues("shared").Inc()
		select {
		case <-f.done:
			return f.obj, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if o.flights == nil {
		o.flights = map[string]*flight{}
	}
	// progress is read under the lock, before the read starts: a later
	// event joins only if this read started after its revision.
	f := &flight{from: progress(), done: make(chan struct{})}
	o.flights[key] = f
	o.mu.Unlock()
	o.m.ownerLookups.WithLabelValues("read").Inc()

	f.err = errors.New("the owner read did not finish") // until it does: a panic fails the sharers
	defer func() {
		close(f.done)
		o.mu.Lock()
		if o.flights[key] == f {
			delete(o.flights, key)
		}
		o.mu.Unlock()
	}()
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), readTimeout)
	defer cancel()
	f.obj, f.err = read(rctx, namespace, name)
	return f.obj, f.err
}
