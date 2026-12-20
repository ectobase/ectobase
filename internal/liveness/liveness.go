// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package liveness decides from a Lease whether what renews it is live, and
// whether it is lost: it stopped renewing for longer than its Lease's
// duration plus a grace period (recovery spec §3). The host scheduler, the
// capacity reporter and the hostwatch apply it to Hosts, the lifecycle
// controller to pools.
//
// A Lease's renewTime is written by its renewer's clock, which may be skewed
// against the local one by any amount. It is therefore never compared with
// the local clock: an Observer times renewals as it sees them, as the
// Kubernetes node lifecycle controller does. A renewTime is only used to
// tell that the Lease was renewed, by its value changing.
package liveness

import (
	"strconv"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Observer records, per Lease, the last renewTime it saw and the local time
// it first saw it. A holder is live until one leaseDurationSeconds after
// that, and lost once a grace period has passed on top. A Lease that was
// never renewed (no renewTime or no duration), or none at all, is neither:
// what never ran has nothing to recover.
//
// Nothing is Lost before a whole duration plus grace has passed since an
// Observer first saw it, so a process that starts, or takes leadership and
// Resets, never mistakes its own downtime for a loss (Frozen).
//
// The zero Observer is ready to use; it is safe for concurrent use. Times
// passed to it are local.
type Observer struct {
	mu   sync.Mutex
	seen map[types.NamespacedName]observation
}

type observation struct {
	uid types.UID
	// rv is the resourceVersion of the Lease last looked at, as a number
	// (an etcd revision; 0 if it is none): a copy older than one seen
	// already, from a cache that lags, is ignored.
	rv uint64
	// holder is the Lease's holder: another holder is observed anew.
	holder string
	// renew is the renewTime value seen, only ever compared for change.
	renew time.Time
	// at is the local time renew was first seen.
	at time.Time
	// duration is the Lease's duration at the last look.
	duration time.Duration
	// revived is whether, when renew was first seen, the holder was not
	// live by a renewal seen to happen: the renewal before it had expired
	// by then, or was only found (not changed), or there was none.
	revived bool
	// changed is whether renew replaced a renewTime seen before: a renewal
	// seen to happen, not one only found (after a start or a Reset).
	changed bool
}

// observe records lease at now and returns its observation. ok is false for
// a Lease never renewed.
func (o *Observer) observe(lease *coordinationv1.Lease, now time.Time) (observation, bool) {
	if lease == nil || lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return observation{}, false
	}
	key := types.NamespacedName{Namespace: lease.Namespace, Name: lease.Name}
	renew := lease.Spec.RenewTime.Time
	var holder string
	if lease.Spec.HolderIdentity != nil {
		holder = *lease.Spec.HolderIdentity
	}
	duration := time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second

	o.mu.Lock()
	defer o.mu.Unlock()
	if o.seen == nil {
		o.seen = map[types.NamespacedName]observation{}
	}
	prev, ok := o.seen[key]
	rv, _ := strconv.ParseUint(lease.ResourceVersion, 10, 64)
	if ok && prev.uid == lease.UID && rv != 0 && rv < prev.rv {
		// A copy older than one seen (a lagging cache, after a read past
		// it): it tells nothing new, and must not pass for a renewal.
		return prev, true
	}
	if !ok || prev.uid != lease.UID || prev.holder != holder || !prev.renew.Equal(renew) {
		changed := ok && prev.uid == lease.UID && prev.holder == holder
		revived := !changed || !prev.changed || !now.Before(prev.at.Add(prev.duration))
		prev = observation{uid: lease.UID, holder: holder, renew: renew, at: now, revived: revived, changed: changed}
	}
	prev.duration = duration
	prev.rv = max(prev.rv, rv)
	o.seen[key] = prev
	return prev, true
}

// Expiry returns when, by the local clock, the holder of lease stops being
// live unless it renews again: when its current renewTime was first seen,
// plus its duration. It records lease at now. ok is false for a Lease never
// renewed.
func (o *Observer) Expiry(lease *coordinationv1.Lease, now time.Time) (time.Time, bool) {
	obs, ok := o.observe(lease, now)
	return obs.at.Add(obs.duration), ok
}

// Live reports whether the holder of lease is live at now: less than its
// duration has passed since its current renewTime was first seen.
func (o *Observer) Live(lease *coordinationv1.Lease, now time.Time) bool {
	expiry, ok := o.Expiry(lease, now)
	return ok && now.Before(expiry)
}

// Lost reports whether the holder of lease is lost at now: its Lease
// expired, by the local clock, at least grace before now.
func (o *Observer) Lost(lease *coordinationv1.Lease, now time.Time, grace time.Duration) bool {
	expiry, ok := o.Expiry(lease, now)
	return ok && !now.Before(expiry.Add(grace))
}

// Next returns how long after now the holder of lease is lost unless the
// Lease is renewed, so a controller can look again then without any event:
// 0 when it is lost already, or never can be.
func (o *Observer) Next(lease *coordinationv1.Lease, now time.Time, grace time.Duration) time.Duration {
	expiry, ok := o.Expiry(lease, now)
	if !ok {
		return 0
	}
	if at := expiry.Add(grace); now.Before(at) {
		return at.Sub(now)
	}
	return 0
}

// BecameLive reports whether the holder of lease is Renewed at now by a
// renewal that revived it: the renewal before it had expired, or was only
// found, not seen to happen. A heartbeat of a holder Renewed already did
// not make it live, and neither did a renewTime only found (at a start,
// after a Reset, or of a Lease made anew), which may have been written long
// ago by a holder that is gone. It tells the same however often, and by
// whom, the renewal is looked at.
func (o *Observer) BecameLive(lease *coordinationv1.Lease, now time.Time) bool {
	obs, ok := o.observe(lease, now)
	return ok && now.Before(obs.at.Add(obs.duration)) && obs.changed && obs.revived
}

// Renewed reports whether the holder of lease is live at now by a renewal
// seen to happen: its current renewTime replaced one seen before. A
// renewTime first seen (after a start or a Reset) is no evidence that the
// holder still renews: it may be one written long ago.
func (o *Observer) Renewed(lease *coordinationv1.Lease, now time.Time) bool {
	obs, ok := o.observe(lease, now)
	return ok && now.Before(obs.at.Add(obs.duration)) && obs.changed
}

// Forget drops what was seen of the Lease key, a Lease that is gone.
func (o *Observer) Forget(key types.NamespacedName) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.seen, key)
}

// Retain forgets every Lease of namespace that is not in leases, the
// namespace's Leases as just listed.
func (o *Observer) Retain(namespace string, leases []coordinationv1.Lease) {
	keep := make(map[string]bool, len(leases))
	for i := range leases {
		keep[leases[i].Name] = true
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for key := range o.seen {
		if key.Namespace == namespace && !keep[key.Name] {
			delete(o.seen, key)
		}
	}
}

// Reset forgets everything seen. A controller resets its Observer when it
// takes leadership: it was not watching before, so nothing it saw earlier
// may count towards a loss.
func (o *Observer) Reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seen = nil
}
