// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
)

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want Outcome
	}{
		{"stale epoch", eristatus.StaleEpoch("x"), Superseded},
		{"fenced", eristatus.Fenced("x"), Superseded},
		{"wrapped stale epoch", fmt.Errorf("creating machine: %w", eristatus.StaleEpoch("x")), Superseded},
		{"conflict", eristatus.Conflict("x"), Conflict},
		{"mode conflict", eristatus.ModeConflict("x"), Conflict},
		{"unsupported", eristatus.Unsupported("x"), Invalid},
		{"invalid argument", status.Error(codes.InvalidArgument, "x"), Invalid},
		{"unbuildable request", fmt.Errorf("%w: no context", ErrInvalid), Invalid},
		{"unavailable", status.Error(codes.Unavailable, "x"), Transient},
		{"deadline exceeded", status.Error(codes.DeadlineExceeded, "x"), Transient},
		{"not found", status.Error(codes.NotFound, "x"), Transient},
		{"not a gRPC error", errors.New("boom"), Transient},
		{"insufficient capacity", eristatus.InsufficientCapacity("x"), NoFit},
		{"wrapped insufficient capacity", fmt.Errorf("creating machine: %w", eristatus.InsufficientCapacity("x")), NoFit},
		{"resource exhausted without the reason", status.Error(codes.ResourceExhausted, "x"), Transient},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Classify(tt.err); got != tt.want {
				t.Fatalf("Classify = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestOutcomeReason(t *testing.T) {
	for o, want := range map[Outcome]string{
		Transient:  "",
		Superseded: runtimev1alpha1.ReasonSuperseded,
		Conflict:   runtimev1alpha1.ReasonConflict,
		Invalid:    runtimev1alpha1.ReasonInvalid,
		NoFit:      runtimev1alpha1.ReasonInsufficientCapacity,
	} {
		if got := o.Reason(); got != want {
			t.Errorf("%v.Reason() = %q, want %q", o, got, want)
		}
	}
}

func TestOutcomeString(t *testing.T) {
	if got := NoFit.String(); got != "NoFit" {
		t.Errorf("NoFit.String() = %q", got)
	}
}
