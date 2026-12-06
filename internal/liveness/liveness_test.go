// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package liveness

import (
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var now = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

const grace = 20 * time.Second

// renewed is a Lease renewed ago before now, for seconds.
func renewed(ago time.Duration, seconds int32) *coordinationv1.Lease {
	t := metav1.NewMicroTime(now.Add(-ago))
	return &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{RenewTime: &t, LeaseDurationSeconds: &seconds}}
}

func TestLost(t *testing.T) {
	tests := []struct {
		name  string
		lease *coordinationv1.Lease
		want  bool
	}{
		{"no Lease", nil, false},
		{"never renewed", &coordinationv1.Lease{}, false},
		{"live", renewed(10*time.Second, 40), false},
		{"expired within the grace period", renewed(50*time.Second, 40), false},
		{"expired exactly a grace period ago", renewed(60*time.Second, 40), true},
		{"expired longer than the grace period", renewed(70*time.Second, 40), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Lost(tt.lease, now, grace); got != tt.want {
				t.Fatalf("Lost = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNext(t *testing.T) {
	tests := []struct {
		name  string
		lease *coordinationv1.Lease
		want  time.Duration
	}{
		{"no Lease", nil, 0},
		{"live: its expiry plus the grace period", renewed(10*time.Second, 40), 50 * time.Second},
		{"expired within the grace period", renewed(50*time.Second, 40), 10 * time.Second},
		{"lost already", renewed(70*time.Second, 40), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Next(tt.lease, now, grace); got != tt.want {
				t.Fatalf("Next = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFrozenFor(t *testing.T) {
	tests := []struct {
		name  string
		since time.Time
		want  time.Duration
	}{
		{"not watching yet", time.Time{}, grace},
		{"just started", now, grace},
		{"watching for part of the grace period", now.Add(-5 * time.Second), 15 * time.Second},
		{"watching for exactly the grace period", now.Add(-grace), 0},
		{"watching for longer", now.Add(-time.Minute), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FrozenFor(tt.since, now, grace); got != tt.want {
				t.Fatalf("FrozenFor = %v, want %v", got, tt.want)
			}
		})
	}
}
