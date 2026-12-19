// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package progress_test

import (
	"context"
	"testing"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ectobase/ectobase/internal/progress"
)

func TestTracker(t *testing.T) {
	var tr progress.Tracker
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	if tr.Stalled(t0, time.Minute) {
		t.Fatal("idle is progress")
	}
	end := tr.Begin(t0)
	if tr.Stalled(t0.Add(59*time.Second), time.Minute) {
		t.Fatal("within the bound")
	}
	if !tr.Stalled(t0.Add(61*time.Second), time.Minute) {
		t.Fatal("a reconcile in flight past the bound is a stall")
	}
	end()
	if tr.Stalled(t0.Add(2*time.Minute), time.Minute) {
		t.Fatal("finished: idle again")
	}
	e1, e2 := tr.Begin(t0), tr.Begin(t0.Add(time.Minute))
	e1()
	if !tr.Stalled(t0.Add(130*time.Second), time.Minute) {
		t.Fatal("the oldest reconcile still in flight decides")
	}
	e2()
	if tr.Stalled(t0.Add(time.Hour), time.Minute) {
		t.Fatal("both finished: idle again")
	}
}

func TestTrackerEndTwice(t *testing.T) {
	var tr progress.Tracker
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	e1 := tr.Begin(t0)
	e1()
	_ = tr.Begin(t0)
	e1()
	if !tr.Stalled(t0.Add(2*time.Minute), time.Minute) {
		t.Fatal("ending a reconcile twice ends no other")
	}
}

// blocking is a reconciler that reports it started, then waits for release.
type blocking struct{ started, release chan struct{} }

func (b blocking) Reconcile(context.Context, reconcile.Request) (reconcile.Result, error) {
	b.started <- struct{}{}
	<-b.release
	return reconcile.Result{}, nil
}

func TestWrap(t *testing.T) {
	var tr progress.Tracker
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	now := t0
	b := blocking{started: make(chan struct{}), release: make(chan struct{})}
	r := progress.Wrap(b, &tr, func() time.Time { return now })
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := r.Reconcile(context.Background(), ctrl.Request{}); err != nil {
			t.Error(err)
		}
	}()
	<-b.started
	if !tr.Stalled(t0.Add(2*time.Minute), time.Minute) {
		t.Fatal("a wrapped reconcile in flight is tracked from its start")
	}
	close(b.release)
	<-done
	if tr.Stalled(t0.Add(2*time.Minute), time.Minute) {
		t.Fatal("a wrapped reconcile that returned is no longer in flight")
	}
}
