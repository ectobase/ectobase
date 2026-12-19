// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package progress_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ectobase/ectobase/internal/progress"
)

// clock is a local clock a test moves.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// eventually polls cond for up to five seconds.
func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReadyzFollowsRenewals(t *testing.T) {
	clk := &clock{now: time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)}
	cl := fake.NewClientBuilder().Build()
	var synced atomic.Bool
	tr := &progress.Tracker{}
	r := &progress.Renewer{
		Client:    cl,
		Namespace: "ectobase-election",
		Name:      "test-progress",
		Holder:    "pod-a",
		Duration:  20 * time.Second,
		Interval:  5 * time.Millisecond,
		Bound:     time.Minute,
		Tracker:   tr,
		Synced:    synced.Load,
		Now:       clk.Now,
	}
	if !r.NeedLeaderElection() {
		t.Fatal("only the leader renews")
	}
	if err := r.Check(nil); err != nil {
		t.Fatalf("a process that does not lead has no progress to report, and is ready: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	eventually(t, func() bool { return r.Check(nil) != nil }, "leading before its caches synced: renewed nothing, not ready")

	synced.Store(true)
	eventually(t, func() bool { return r.Check(nil) == nil }, "renewed: ready")
	lease := &coordinationv1.Lease{}
	if err := cl.Get(ctx, client.ObjectKey{Namespace: "ectobase-election", Name: "test-progress"}, lease); err != nil {
		t.Fatal(err)
	}
	if *lease.Spec.HolderIdentity != "pod-a" || *lease.Spec.LeaseDurationSeconds != 20 {
		t.Fatalf("the Lease: %+v", lease.Spec)
	}

	end := tr.Begin(clk.Now())
	clk.Add(30 * time.Second)
	eventually(t, func() bool { return r.Check(nil) == nil }, "within the bound: still renewed, ready")
	clk.Add(45 * time.Second)
	eventually(t, func() bool { return r.Check(nil) != nil }, "stalled past the bound and the Lease's duration: not ready")

	end()
	eventually(t, func() bool { return r.Check(nil) == nil }, "progresses again: ready")

	synced.Store(false)
	clk.Add(21 * time.Second)
	eventually(t, func() bool { return r.Check(nil) != nil }, "caches no longer synced for a whole duration: not ready")

	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := r.Check(nil); err != nil {
		t.Fatalf("no longer leading: ready again: %v", err)
	}
}

// TestRenewerGivesUpTheLeadOnAStall: a leader whose reconcile stays in
// flight past the bound plus the Lease's duration stops (Start returns an
// error, so its manager exits and a standby takes the lead): a hung
// reconcile must not hold the lead forever. Caches that never sync do not
// stop it (a slow first sync is no stall).
func TestRenewerGivesUpTheLeadOnAStall(t *testing.T) {
	clk := &clock{now: time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)}
	tr := &progress.Tracker{}
	var synced atomic.Bool
	synced.Store(true)
	r := &progress.Renewer{
		Client: fake.NewClientBuilder().Build(), Namespace: "ectobase-election", Name: "test-progress", Holder: "pod-a",
		Duration: 20 * time.Second, Interval: 5 * time.Millisecond, Bound: time.Minute,
		Tracker: tr, Synced: synced.Load, Now: clk.Now,
	}
	done := make(chan error, 1)
	go func() { done <- r.Start(context.Background()) }()
	eventually(t, func() bool { return r.Check(nil) == nil }, "renewed")

	synced.Store(false)
	clk.Add(10 * time.Minute)
	select {
	case err := <-done:
		t.Fatalf("unsynced caches stopped the renewer: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	synced.Store(true)

	end := tr.Begin(clk.Now())
	defer end()
	clk.Add(time.Minute + 19*time.Second)
	select {
	case err := <-done:
		t.Fatalf("stopped within the bound plus the duration: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	clk.Add(2 * time.Second)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a stalled leader stopped without an error: its manager would not exit")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a stalled leader keeps the lead")
	}
}
