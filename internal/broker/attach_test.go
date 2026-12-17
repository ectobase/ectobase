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
