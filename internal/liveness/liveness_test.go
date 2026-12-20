// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package liveness

import (
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// start is the local clock when an Observer first looks.
var start = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

const grace = 20 * time.Second

// lease is the Lease h, renewed at renew (by its renewer's clock), for seconds.
func lease(renew time.Time, seconds int32) *coordinationv1.Lease {
	t := metav1.NewMicroTime(renew)
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "leases", Name: "h", UID: "lease-uid"},
		Spec:       coordinationv1.LeaseSpec{RenewTime: &t, LeaseDurationSeconds: &seconds},
	}
}

func TestNeverRenewedIsNeverLost(t *testing.T) {
	var o Observer
	for _, l := range []*coordinationv1.Lease{nil, {}, {Spec: coordinationv1.LeaseSpec{RenewTime: &metav1.MicroTime{Time: start}}}} {
		for _, at := range []time.Time{start, start.Add(24 * time.Hour)} {
			if o.Lost(l, at, grace) || o.Live(l, at) {
				t.Fatalf("a Lease never renewed (%v) is neither live nor lost at %v", l, at)
			}
			if n := o.Next(l, at, grace); n != 0 {
				t.Fatalf("Next = %v for a Lease never renewed, want 0: it can never be lost", n)
			}
		}
	}
}

// TestTimesRenewalsByTheLocalClock pins that only the local time a renewTime
// was first seen counts, never the renewTime itself: a holder is live until
// one duration after that, and Lost once a grace period has passed on top.
func TestTimesRenewalsByTheLocalClock(t *testing.T) {
	// An hour old by the local clock: a renewer whose clock lags.
	l := lease(start.Add(-time.Hour), 40)
	var o Observer
	steps := []struct {
		after      time.Duration
		live, lost bool
		next       time.Duration
	}{
		{0, true, false, 60 * time.Second},
		{39 * time.Second, true, false, 21 * time.Second},
		{40 * time.Second, false, false, 20 * time.Second},
		{59 * time.Second, false, false, time.Second},
		{60 * time.Second, false, true, 0},
		{time.Hour, false, true, 0},
	}
	for _, s := range steps {
		at := start.Add(s.after)
		if got := o.Live(l, at); got != s.live {
			t.Errorf("%v after it was first seen: Live = %v, want %v", s.after, got, s.live)
		}
		if got := o.Lost(l, at, grace); got != s.lost {
			t.Errorf("%v after it was first seen: Lost = %v, want %v", s.after, got, s.lost)
		}
		if got := o.Next(l, at, grace); got != s.next {
			t.Errorf("%v after it was first seen: Next = %v, want %v", s.after, got, s.next)
		}
	}
	if e, ok := o.Expiry(l, start.Add(time.Hour)); !ok || !e.Equal(start.Add(40*time.Second)) {
		t.Fatalf("Expiry = %v, %v; want when it was first seen plus its duration, %v", e, ok, start.Add(40*time.Second))
	}
}

// TestASkewedRenewerStaysLive is the reason the Observer exists: a renewer
// whose clock lags far behind writes renewTimes long past by the local clock,
// but they keep changing, so it is renewing and must stay live.
func TestASkewedRenewerStaysLive(t *testing.T) {
	var o Observer
	behind := -3 * time.Hour
	for i := range 100 {
		at := start.Add(time.Duration(i) * 10 * time.Second)
		l := lease(at.Add(behind), 40)
		if !o.Live(l, at) || o.Lost(l, at, grace) {
			t.Fatalf("renewal %d, renewed every 10s by a clock 3h behind: Live = %v, Lost = %v; want live", i, o.Live(l, at), o.Lost(l, at, grace))
		}
	}
	// A renewer whose clock runs ahead is no more live than it renews.
	ahead := lease(start.Add(3*time.Hour), 40)
	if o.Live(ahead, start.Add(time.Hour)) != true || o.Lost(ahead, start.Add(time.Hour+time.Minute), grace) != true {
		t.Fatal("a renewTime in the future counts from when it is first seen, like any other")
	}
}

func TestOnlyAChangeOfTheRenewTimeRenews(t *testing.T) {
	var o Observer
	l := lease(start, 40)
	o.Live(l, start)
	same := l.DeepCopy()
	same.Spec.LeaseTransitions = new(int32(1))
	if !o.Lost(same, start.Add(time.Minute), grace) {
		t.Fatal("an update that leaves renewTime alone is no renewal")
	}
	// Another holder is observed anew (TestAHolderChangeRestartsTheObservation):
	// first seen now, but no renewal seen to happen.
	other := l.DeepCopy()
	other.Spec.HolderIdentity = new("someone-else")
	if o.Lost(other, start.Add(time.Minute), grace) || o.Renewed(other, start.Add(time.Minute)) {
		t.Fatal("another holder's Lease is observed anew, and not renewed")
	}
	renewed := lease(start.Add(time.Second), 40)
	if o.Lost(renewed, start.Add(time.Minute), grace) || !o.Live(renewed, start.Add(time.Minute)) {
		t.Fatal("a new renewTime is a renewal, seen now")
	}
	// The same renewTime under a new UID is a new Lease, seen now.
	recreated := lease(start.Add(time.Second), 40)
	recreated.UID = "other-uid"
	if !o.Live(recreated, start.Add(3*time.Minute)) {
		t.Fatal("a re-created Lease is first seen when it is seen")
	}
}

func TestLeasesAreObservedApart(t *testing.T) {
	var o Observer
	a, b := lease(start, 40), lease(start, 40)
	b.Name, b.UID = "other", "other-uid"
	o.Live(a, start)
	if !o.Live(b, start.Add(time.Minute)) {
		t.Fatal("a Lease of another name is first seen when it is seen")
	}
	if !o.Lost(a, start.Add(time.Minute), grace) {
		t.Fatal("observing another Lease renewed this one")
	}
}

func TestDurationIsTheLeasesCurrentOne(t *testing.T) {
	var o Observer
	o.Live(lease(start, 40), start)
	if o.Live(lease(start, 10), start.Add(20*time.Second)) {
		t.Fatal("a Lease whose duration shrank is live only for its current duration")
	}
}

func TestForgetResetAndRetain(t *testing.T) {
	var o Observer
	l := lease(start, 40)
	o.Live(l, start)
	o.Forget(types.NamespacedName{Namespace: "leases", Name: "h"})
	if !o.Live(l, start.Add(time.Hour)) {
		t.Fatal("a forgotten Lease is first seen again when it is seen again")
	}
	o.Reset()
	if !o.Live(l, start.Add(2*time.Hour)) {
		t.Fatal("after a reset every Lease is first seen again when it is seen again")
	}

	other := lease(start, 40)
	other.Name = "gone"
	o.Live(other, start.Add(2*time.Hour))
	o.Retain("leases", []coordinationv1.Lease{*l})
	if !o.Live(other, start.Add(3*time.Hour)) {
		t.Fatal("a Lease missing from the retained list was not forgotten")
	}
	if !o.Lost(l, start.Add(3*time.Hour), grace) {
		t.Fatal("a retained Lease was forgotten")
	}
	o.Retain("elsewhere", nil)
	if !o.Lost(l, start.Add(3*time.Hour), grace) {
		t.Fatal("retaining another namespace forgot this one's Leases")
	}
}

// TestBecameLive pins what wakes a waiting instance: a renewal seen to
// happen (Renewed) that revives a holder whose earlier one had expired, or
// that is the first renewal seen, however often it is looked at, while a
// heartbeat of a live holder does not. A renewTime only found (at a start,
// after a Reset, or of a Lease made anew) is none: it may have been
// written long ago, by a holder that is gone.
func TestBecameLive(t *testing.T) {
	var o Observer
	if o.BecameLive(lease(start, 10), start) {
		t.Fatal("a renewTime first seen is no renewal seen")
	}
	if !o.BecameLive(lease(start.Add(time.Second), 10), start.Add(time.Second)) {
		t.Fatal("the first renewal seen makes the holder live")
	}
	if !o.BecameLive(lease(start.Add(time.Second), 10), start.Add(2*time.Second)) {
		t.Fatal("looking at the same renewal again tells the same")
	}
	if o.BecameLive(lease(start.Add(5*time.Second), 10), start.Add(5*time.Second)) {
		t.Fatal("a heartbeat of a live holder makes no room")
	}
	if o.BecameLive(lease(start.Add(5*time.Second), 10), start.Add(time.Minute)) {
		t.Fatal("an expired holder is not live")
	}
	revived := lease(start.Add(time.Minute), 10)
	o.Live(revived, start.Add(time.Minute)) // seen first by someone else
	if !o.BecameLive(revived, start.Add(time.Minute)) {
		t.Fatal("a renewal after the holder expired revives it, whoever saw it first")
	}
	o.Reset()
	if o.BecameLive(lease(start.Add(2*time.Minute), 10), start.Add(2*time.Minute)) {
		t.Fatal("after a reset, a renewTime first seen is no renewal seen")
	}
	if !o.BecameLive(lease(start.Add(2*time.Minute+time.Second), 10), start.Add(2*time.Minute+time.Second)) {
		t.Fatal("after a reset, the first renewal seen makes the holder live")
	}
	remade := lease(start.Add(3*time.Minute), 10)
	remade.UID = "another-lease-uid"
	if o.BecameLive(remade, start.Add(3*time.Minute)) {
		t.Fatal("the renewTime of a Lease made anew is no renewal seen")
	}
	if o.BecameLive(nil, start) || o.BecameLive(&coordinationv1.Lease{}, start) {
		t.Fatal("a Lease never renewed is never live")
	}
}

// Renewed: live by a renewal seen to happen, not by a renewTime first seen
// (after a start or a Reset, an old renewTime is no evidence the holder
// still renews).
func TestRenewed(t *testing.T) {
	var o Observer
	if o.Renewed(lease(start, 10), start) {
		t.Fatal("a renewTime first seen is no renewal seen")
	}
	if !o.Renewed(lease(start.Add(time.Second), 10), start.Add(time.Second)) {
		t.Fatal("a changed renewTime is a renewal seen")
	}
	if o.Renewed(lease(start.Add(time.Second), 10), start.Add(time.Minute)) {
		t.Fatal("an expired holder is not renewed")
	}
	o.Reset()
	if o.Renewed(lease(start.Add(2*time.Minute), 10), start.Add(2*time.Minute)) {
		t.Fatal("after a reset, a renewTime first seen is no renewal seen")
	}
	if !o.Renewed(lease(start.Add(2*time.Minute+time.Second), 10), start.Add(2*time.Minute+time.Second)) {
		t.Fatal("after a reset, a change is")
	}
	if o.Renewed(nil, start) {
		t.Fatal("no Lease")
	}
}

// TestAHolderChangeRestartsTheObservation: a Lease renewed by another
// holder (a Host recreated: a new incarnation, or a new computelet
// session) is observed anew, as a Lease made anew is: its first renewal by
// the new holder is only found, never a renewal seen to happen (cell
// allocation and fencing design §4.21).
func TestAHolderChangeRestartsTheObservation(t *testing.T) {
	held := func(renew time.Time, holder string) *coordinationv1.Lease {
		l := lease(renew, 10)
		l.Spec.HolderIdentity = &holder
		return l
	}
	var o Observer
	o.Renewed(held(start, "u1/s1"), start)
	if !o.Renewed(held(start.Add(time.Second), "u1/s1"), start.Add(time.Second)) {
		t.Fatal("a renewal by the same holder")
	}
	if o.Renewed(held(start.Add(2*time.Second), "u2/s2"), start.Add(2*time.Second)) {
		t.Fatal("the first renewal by a new holder is a renewal seen")
	}
	if !o.Renewed(held(start.Add(3*time.Second), "u2/s2"), start.Add(3*time.Second)) {
		t.Fatal("the new holder's next renewal")
	}
}

// TestAnOlderCopyIsNoRenewal: a Lease read past a cache, then the cache's
// older copy of it (a lower resourceVersion), must not look like a
// renewal, else a cache that lags would keep a lost holder live by
// alternating with reads past it (cell allocation and fencing design
// §4.21, §4.28).
func TestAnOlderCopyIsNoRenewal(t *testing.T) {
	at := func(rv string, renew time.Time) *coordinationv1.Lease {
		l := lease(renew, 40)
		l.ResourceVersion = rv
		return l
	}
	var o Observer
	cached, fresh := at("5", start.Add(-time.Hour)), at("9", start.Add(-time.Minute))
	o.Live(cached, start)
	o.Live(fresh, start.Add(time.Second))
	for i := range 10 {
		now := start.Add(time.Duration(i+2) * 6 * time.Second)
		o.Live(cached, now)
		o.Live(fresh, now)
	}
	// The renewal read past the cache was first seen at start + 1 s; the
	// cached copies after it renewed nothing.
	if !o.Lost(fresh, start.Add(time.Second+40*time.Second+grace), grace) {
		t.Error("a lagging cache's older copies, alternating with the current Lease, kept the holder from being Lost")
	}
	if o.Lost(cached, start.Add(40*time.Second+grace), grace) {
		t.Error("Lost before a duration and grace passed since the current renewal was first seen")
	}
}
