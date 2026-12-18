// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import "sync"

// stoppable is an open hypervisor watch.
type stoppable interface{ stop() }

// Watches are the open hypervisor watches, per host (spec §4.5). No
// hypervisor watch ever resumes (§10a.2), so nothing else is kept: no
// resourceVersions, no thresholds.
type Watches struct {
	mu     sync.Mutex
	synced bool
	open   map[string]map[stoppable]struct{}
}

// NewWatches returns an empty, unsynced registry.
func NewWatches() *Watches { return &Watches{open: map[string]map[stoppable]struct{}{}} }

// SetSynced records that the revoking instance informer has synced.
func (w *Watches) SetSynced() { w.mu.Lock(); w.synced = true; w.mu.Unlock() }

// Synced reports whether the revoking instance informer has synced.
func (w *Watches) Synced() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.synced }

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

// Revoke ends every open watch of host: an instance left it, so a grant it
// may hold in its cache is no longer its. Its clients relist, and the relist
// no longer contains what host lost.
func (w *Watches) Revoke(host string) {
	w.mu.Lock()
	ws := w.open[host]
	delete(w.open, host)
	w.mu.Unlock()
	for s := range ws {
		s.stop()
	}
}
