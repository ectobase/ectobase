// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// fakeCluster stands for the attached central cluster; only its identity matters.
type fakeCluster struct{ cluster.Cluster }

func TestCentralAttacherRetriesUntilCentralAnswersThenAddsAndSetsUp(t *testing.T) {
	attempts := 0
	want := &fakeCluster{}
	var added []manager.Runnable
	var setUp cluster.Cluster
	a := &CentralAttacher{
		Attach: func() (cluster.Cluster, error) {
			attempts++
			if attempts < 3 {
				return nil, errors.New("no matches for runtime.ectobase.dev/v1alpha1")
			}
			return want, nil
		},
		Add:      func(r manager.Runnable) error { added = append(added, r); return nil },
		Setup:    func(c cluster.Cluster) error { setUp = c; return nil },
		Interval: time.Millisecond,
	}
	if !a.NeedLeaderElection() {
		t.Fatal("only the leading broker may attach central's controllers")
	}
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if attempts != 3 {
		t.Errorf("%d attempts, want 3 (two failures, then the attach)", attempts)
	}
	if len(added) != 1 || added[0] != want {
		t.Errorf("added %v, want only the attached cluster", added)
	}
	if setUp != want {
		t.Errorf("Setup got %v, want the attached cluster", setUp)
	}
}

func TestCentralAttacherStopsWithItsContextWhileCentralIsDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	a := &CentralAttacher{
		Attach:   func() (cluster.Cluster, error) { return nil, errors.New("down") },
		Add:      func(manager.Runnable) error { t.Error("added a cluster that never attached"); return nil },
		Setup:    func(cluster.Cluster) error { t.Error("set up controllers without central"); return nil },
		Interval: 5 * time.Millisecond,
	}
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start returned %v when its context ended; a broker shutting down is not an error", err)
	}
}

func TestCentralAttacherReturnsSetupErrors(t *testing.T) {
	boom := errors.New("setting up the broker")
	a := &CentralAttacher{
		Attach:   func() (cluster.Cluster, error) { return &fakeCluster{}, nil },
		Add:      func(manager.Runnable) error { return nil },
		Setup:    func(cluster.Cluster) error { return boom },
		Interval: time.Millisecond,
	}
	if err := a.Start(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Start = %v, want the setup's error: a broker that cannot set up its controllers must stop", err)
	}
}

func TestCentralAttacherReturnsAddErrorsAndSkipsSetup(t *testing.T) {
	boom := errors.New("adding central to the manager")
	setupCalled := false
	a := &CentralAttacher{
		Attach:   func() (cluster.Cluster, error) { return &fakeCluster{}, nil },
		Add:      func(manager.Runnable) error { return boom },
		Setup:    func(cluster.Cluster) error { setupCalled = true; return nil },
		Interval: time.Millisecond,
	}
	if err := a.Start(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Start = %v, want the add's error: a broker that cannot add central to the manager must stop", err)
	}
	if setupCalled {
		t.Error("Setup was called after Add failed; it must not set up controllers on a cluster the manager never got")
	}
}

func TestCentralAttacherIntervalDefaultsWhenZero(t *testing.T) {
	a := &CentralAttacher{}
	if got := a.interval(); got != DefaultAttachInterval {
		t.Errorf("interval() = %v, want DefaultAttachInterval %v", got, DefaultAttachInterval)
	}
	a.Interval = 7 * time.Second
	if got := a.interval(); got != 7*time.Second {
		t.Errorf("interval() = %v, want the configured 7s", got)
	}
}

func TestCentralAttacherNeverAttachesWithACancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a := &CentralAttacher{
		Attach: func() (cluster.Cluster, error) {
			t.Error("Attach was called although ctx was already done")
			return nil, errors.New("down")
		},
		Add:   func(manager.Runnable) error { t.Error("Add was called"); return nil },
		Setup: func(cluster.Cluster) error { t.Error("Setup was called"); return nil },
	}
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start = %v, want nil: a broker shutting down before its first attempt is not an error", err)
	}
}

func TestCentralAttacherAddsNothingWhenShutDownDuringAnAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := &CentralAttacher{
		// The broker shuts down while an attempt runs, which then succeeds:
		// the manager's runnable groups are stopping, and Add would fail.
		Attach: func() (cluster.Cluster, error) { cancel(); return &fakeCluster{}, nil },
		Add:    func(manager.Runnable) error { t.Error("Add was called after ctx ended"); return nil },
		Setup:  func(cluster.Cluster) error { t.Error("Setup was called after ctx ended"); return nil },
	}
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start = %v, want nil: a broker shutting down is not an error", err)
	}
}
