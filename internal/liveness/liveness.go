// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package liveness decides from a Lease whether what renews it is lost: its
// Lease has stayed expired for a grace period. The hostwatch applies it to
// Hosts and the lifecycle controller to pools (recovery spec §3). A Lease
// expires at its renewTime plus its leaseDurationSeconds, as the host
// scheduler defines a live host (hostscheduler.Expiry).
package liveness

import (
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"

	"github.com/ectobase/ectobase/internal/hostscheduler"
)

// Lost reports whether the holder of lease is lost at now: its Lease expired
// at least grace before now. A Lease that was never renewed, or none at all,
// is never lost: what never ran has nothing to recover.
func Lost(lease *coordinationv1.Lease, now time.Time, grace time.Duration) bool {
	expiry, ok := hostscheduler.Expiry(lease)
	return ok && !now.Before(expiry.Add(grace))
}

// Next returns how long after now the holder of lease is lost unless the
// Lease is renewed, so a controller can look again then without any event:
// 0 when it is lost already, or never can be.
func Next(lease *coordinationv1.Lease, now time.Time, grace time.Duration) time.Duration {
	expiry, ok := hostscheduler.Expiry(lease)
	if !ok {
		return 0
	}
	if at := expiry.Add(grace); now.Before(at) {
		return at.Sub(now)
	}
	return 0
}

// FrozenFor returns how long a controller that began watching at since must
// still wait at now before it declares anything lost: until it has watched
// for a full grace (recovery spec §3, Frozen). A controller that just started
// or took leadership can thus not mistake its own downtime for a loss. A
// zero since, not watching yet, waits a whole grace.
func FrozenFor(since, now time.Time, grace time.Duration) time.Duration {
	if since.IsZero() {
		return grace
	}
	if until := since.Add(grace); now.Before(until) {
		return until.Sub(now)
	}
	return 0
}
