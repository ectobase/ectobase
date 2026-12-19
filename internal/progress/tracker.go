// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package progress keeps a controller's progress Lease (cell-controllers
// spec §4): a Tracker records the reconciles in flight, and a Renewer renews
// the Lease only while the controller's caches are synced and no reconcile
// has been in flight longer than a bound. Idle is progress. A fresh progress
// Lease is evidence of liveness and progress, not of correct reconciliation.
package progress

import (
	"context"
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Tracker records when each reconcile in flight began. The zero Tracker is
// ready to use; it is safe for concurrent use.
type Tracker struct {
	mu       sync.Mutex
	next     uint64
	inFlight map[uint64]time.Time
}

// Begin records a reconcile that began at now and returns the func that
// ends it. Calling that func more than once ends it once.
func (t *Tracker) Begin(now time.Time) func() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inFlight == nil {
		t.inFlight = map[uint64]time.Time{}
	}
	id := t.next
	t.next++
	t.inFlight[id] = now
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		delete(t.inFlight, id)
	}
}

// Stalled reports whether a reconcile has been in flight for longer than
// bound at now. Nothing in flight is no stall.
func (t *Tracker) Stalled(now time.Time, bound time.Duration) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, began := range t.inFlight {
		if now.Sub(began) > bound {
			return true
		}
	}
	return false
}

// Wrap returns r with every Reconcile recorded in tr, from its start (by
// now) to its return.
func Wrap(r reconcile.Reconciler, tr *Tracker, now func() time.Time) reconcile.Reconciler {
	return reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		defer tr.Begin(now())()
		return r.Reconcile(ctx, req)
	})
}
