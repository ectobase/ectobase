// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"fmt"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// stoppable is an open hypervisor watch.
type stoppable interface{ stop() }

// Revocations keeps, per host, the resourceVersion below which a watch may
// not resume, and the host's open watches (spec §4.5). It lives in memory;
// the floor covers a restart: no hypervisor watch resumes from before the
// server's own start.
type Revocations struct {
	mu        sync.Mutex
	floor     uint64
	synced    bool
	threshold map[string]uint64
	delivered map[string]uint64
	watches     map[string]map[stoppable]struct{}
}

// NewRevocations returns an empty, unsynced table.
func NewRevocations() *Revocations {
	return &Revocations{threshold: map[string]uint64{}, delivered: map[string]uint64{}, watches: map[string]map[stoppable]struct{}{}}
}

// SetFloor sets the start floor and marks the table synced.
func (r *Revocations) SetFloor(rv uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.floor, r.synced = rv, true
}

// Synced reports whether the floor is set.
func (r *Revocations) Synced() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.synced
}

// open registers w as host's watch; for a resume from *rv it fails with 410
// Gone if rv is below the floor or the host's threshold. Check and register
// are one step, so no revocation slips between them.
func (r *Revocations) open(host string, rv *uint64, w stoppable) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rv != nil && (*rv < r.floor || *rv < r.threshold[host]) {
		return apierrors.NewResourceExpired(fmt.Sprintf("too old resource version: %d: authority was revoked since", *rv))
	}
	if r.watches[host] == nil {
		r.watches[host] = map[stoppable]struct{}{}
	}
	r.watches[host][w] = struct{}{}
	return nil
}

// close unregisters w.
func (r *Revocations) close(host string, w stoppable) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.watches[host], w)
}

// deliver records that w delivers rv to its client; false if w was revoked,
// in which case nothing may be delivered any more.
func (r *Revocations) deliver(host string, w stoppable, rv uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.watches[host][w]; !ok {
		return false
	}
	r.delivered[host] = max(r.delivered[host], rv)
	return true
}

// Revoke records that a change at rv removed authority from host: no watch
// resumes from below max(rv, everything delivered to host + 1), and host's
// open watches end, so their clients relist.
func (r *Revocations) Revoke(host string, rv uint64) {
	r.mu.Lock()
	r.threshold[host] = max(r.threshold[host], rv, r.delivered[host]+1)
	ws := r.watches[host]
	delete(r.watches, host)
	r.mu.Unlock()
	for w := range ws {
		w.stop()
	}
}
