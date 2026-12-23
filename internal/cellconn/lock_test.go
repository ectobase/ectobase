// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// lease answers err, and counts what reaches it.
type lease struct {
	resourcelock.Interface
	err  error
	gets int
}

func (l *lease) Get(context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	l.gets++
	return &resourcelock.LeaderElectionRecord{}, nil, l.err
}
func (l *lease) Create(context.Context, resourcelock.LeaderElectionRecord) error { return l.err }
func (l *lease) Update(context.Context, resourcelock.LeaderElectionRecord) error { return l.err }

// TestLapsedLeadIsGivenUpAtOnce: no request to release a Lease whose renewals
// failed for as long as the leader tries; before that, and before the first
// lead, every request goes out.
func TestLapsedLeadIsGivenUpAtOnce(t *testing.T) {
	api := &lease{}
	l := &lapsingLock{Interface: api, deadline: time.Hour}
	get := func() error { _, _, err := l.Get(t.Context()); return err }
	if err := get(); err != nil || api.gets != 1 {
		t.Fatalf("before the first lead: %v", err)
	}
	if err := l.Create(t.Context(), resourcelock.LeaderElectionRecord{}); err != nil {
		t.Fatal(err)
	}
	if err := get(); err != nil || api.gets != 2 {
		t.Fatalf("a young lead: %v", err)
	}
	old := time.Now().Add(-time.Hour)
	l.renewed.Store(&old)
	api.err = errors.New("unreachable")
	if err := l.Update(t.Context(), resourcelock.LeaderElectionRecord{}); err == nil {
		t.Fatal("a failed renewal succeeded")
	}
	if err := get(); err == nil || api.gets != 2 {
		t.Errorf("a lapsed lead: %v, %d requests", err, api.gets)
	}
	api.err = nil
	if err := l.Update(t.Context(), resourcelock.LeaderElectionRecord{}); err != nil {
		t.Fatal(err)
	}
	if err := get(); err != nil {
		t.Errorf("renewed after all: %v", err)
	}
}
