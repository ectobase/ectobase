// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package progress

import (
	"fmt"
	"net/http"
	"sync"
	"time"
)

// renewState is what Check reads: whether Start runs (the process leads),
// and the local time of the last renewal that succeeded.
type renewState struct {
	mu      sync.Mutex
	leading bool
	last    time.Time
}

func (s *renewState) lead() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leading, s.last = true, time.Time{}
}

func (s *renewState) unlead() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leading = false
}

func (s *renewState) renewed(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last = at
}

// Check is the readiness check "progress" (a healthz.Checker): it fails
// while the process leads and its last successful renewal is not within the
// Lease's duration, or there was none since it took the lead. A process that
// does not lead passes: it has no progress to report, and a standby replica
// that is never Ready would hold up every rolling update.
func (r *Renewer) Check(_ *http.Request) error {
	r.state.mu.Lock()
	leading, last := r.state.leading, r.state.last
	r.state.mu.Unlock()
	if !leading {
		return nil
	}
	if last.IsZero() {
		return fmt.Errorf("the progress Lease %s/%s was not renewed since this process took the lead", r.Namespace, r.Name)
	}
	if ago := r.now().Sub(last); ago >= r.duration() {
		return fmt.Errorf("the progress Lease %s/%s was last renewed %s ago, its duration is %s", r.Namespace, r.Name, ago.Round(time.Second), r.duration())
	}
	return nil
}
