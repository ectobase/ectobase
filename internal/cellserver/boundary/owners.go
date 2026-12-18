// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"sync"
	"time"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// ownerReadTimeout bounds a shared owner read: it runs detached from the
// request that started it, which may end while others wait for it.
const ownerReadTimeout = 10 * time.Second

// ownerReads coalesces the owner reads of concurrent hypervisor watch
// events by namespace/name. A read is a linearizable etcd read, so its
// answer is the owner's state at some revision at or after the moment it
// started. An event at revision x may take the answer of a read in flight
// only if that read started once the revocation watch's progress was at
// least x: progress x means etcd had committed x, so the read's revision is
// at least x, as a read of its own would be. Otherwise it starts a read of
// its own, which later events of up to the progress at its start may share.
// A finished read is never reused: only reads in flight are shared.
type ownerReads struct {
	mu      sync.Mutex
	flights map[string]*ownerFlight
}

type ownerFlight struct {
	from uint64 // the revocation watch's progress when the read started
	done chan struct{}
	inst *runtimeapi.MachineInstance
	err  error // set before done closes: a read that panicked fails its sharers
}

// get returns the owner namespace/name for an event at revision rv:
// shared from a read in flight that started at progress rv or later, or
// read now by read. progress is the revocation watch's progress (callers
// have waited for it to reach rv).
func (o *ownerReads) get(ctx context.Context, namespace, name string, rv uint64, progress func() uint64,
	read func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error)) (*runtimeapi.MachineInstance, error) {
	key := namespace + "/" + name
	o.mu.Lock()
	if f := o.flights[key]; f != nil && f.from >= rv {
		o.mu.Unlock()
		ownerLookups.WithLabelValues("shared").Inc()
		select {
		case <-f.done:
			return f.inst, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if o.flights == nil {
		o.flights = map[string]*ownerFlight{}
	}
	// progress is read under the lock, before the read starts: a later
	// event joins only if this read started after its revision.
	f := &ownerFlight{from: progress(), done: make(chan struct{})}
	o.flights[key] = f
	o.mu.Unlock()
	ownerLookups.WithLabelValues("read").Inc()

	f.err = errors.New("the owner read did not finish") // until it does: a panic fails the sharers
	defer func() {
		close(f.done)
		o.mu.Lock()
		if o.flights[key] == f {
			delete(o.flights, key)
		}
		o.mu.Unlock()
	}()
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ownerReadTimeout)
	defer cancel()
	f.inst, f.err = read(rctx, namespace, name)
	return f.inst, f.err
}

// ownerAfter is the owner lookup of a hypervisor watch event at revision
// rv: Owner, coalesced with the reads of other events (ownerReads).
func (b *Boundary) ownerAfter(rv uint64) OwnerLookup {
	return func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
		return b.owners.get(ctx, namespace, name, rv, b.Watches.Progress, b.owner)
	}
}
