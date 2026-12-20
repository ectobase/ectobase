// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fencingtoken

import (
	"fmt"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Progress decides whether an election Lease is live from the progress one
// cell-apiserver replica observes on it (cell allocation and fencing design
// §3.5, §4.28): a write of the Lease (its UID, holder, transitions or
// renewTime changed) first seen by this replica less than the Lease's
// leaseDurationSeconds ago, by this replica's monotonic clock. A renewTime
// is only ever compared for change, never with a clock, so neither the
// holder's skew nor the server's makes a tenure live or expired.
//
// The state found at the first look (after the replica started) is no
// progress: it may have been written long ago by a holder that is gone. A
// replica that starts therefore waits for the holder's next renewal. A
// renewal counts from the moment this replica first saw it, which is never
// earlier than its commit; Observe is called both by a poll of the
// election Leases and by every admission read, so a renewal is first seen
// within one poll period while the poll runs, and an admission never
// counts a renewal as older than it saw it.
//
// The zero Progress is ready to use; it is safe for concurrent use. Times
// passed to it are this replica's (time.Now, with its monotonic reading).
type Progress struct {
	mu   sync.Mutex
	seen map[types.NamespacedName]progressState
}

type progressState struct {
	uid         types.UID
	holder      string
	transitions int32
	renew       time.Time
	// at is when this state was first seen.
	at time.Time
	// moved is whether it replaced a state seen before: a write observed,
	// not one found at the first look.
	moved bool
}

// Observe records l as seen at now.
func (p *Progress) Observe(l *coordinationv1.Lease, now time.Time) {
	p.observe(l, now)
}

func (p *Progress) observe(l *coordinationv1.Lease, now time.Time) progressState {
	t := Of(l)
	cur := progressState{uid: t.LeaseUID, holder: t.Holder, transitions: t.Transitions, at: now}
	if l.Spec.RenewTime != nil {
		cur.renew = l.Spec.RenewTime.Time
	}
	key := types.NamespacedName{Namespace: l.Namespace, Name: l.Name}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.seen == nil {
		p.seen = map[types.NamespacedName]progressState{}
	}
	prev, ok := p.seen[key]
	if ok && prev.uid == cur.uid && prev.holder == cur.holder && prev.transitions == cur.transitions && prev.renew.Equal(cur.renew) {
		return prev
	}
	cur.moved = ok
	p.seen[key] = cur
	return cur
}

// Live observes l at now and returns nil iff this replica saw it written
// less than its leaseDurationSeconds before now; else an error wrapping
// ErrExpired, which the client retries: the holder may renew yet.
func (p *Progress) Live(l *coordinationv1.Lease, now time.Time) error {
	s := p.observe(l, now)
	if l.Spec.LeaseDurationSeconds == nil {
		return fmt.Errorf("fencing token not current: %w: it records no duration", ErrExpired)
	}
	d := time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second
	switch {
	case !s.moved:
		return fmt.Errorf("fencing token not current: %w: this cell-apiserver has not yet seen it renewed since it started watching: retry once it is renewed", ErrExpired)
	case !now.Before(s.at.Add(d)):
		return fmt.Errorf("fencing token not current: %w: this cell-apiserver has seen no renewal of it for %s: retry once it is renewed", ErrExpired, d)
	}
	return nil
}

// Absent records that the election Lease namespace/name did not exist at
// now: its creation, seen next, is a write observed.
func (p *Progress) Absent(namespace, name string, now time.Time) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.seen == nil {
		p.seen = map[types.NamespacedName]progressState{}
	}
	if prev, ok := p.seen[key]; !ok || prev.uid != "" {
		p.seen[key] = progressState{at: now, moved: ok}
	}
}
