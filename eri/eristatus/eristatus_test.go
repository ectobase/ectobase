// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package eristatus

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestErrors(t *testing.T) {
	tests := []struct {
		err    error
		code   codes.Code
		reason string
	}{
		{StaleEpoch("epoch %d < %d", 1, 2), codes.FailedPrecondition, ReasonStaleEpoch},
		{Fenced("fenced up to %d", 3), codes.FailedPrecondition, ReasonFenced},
		{Conflict("id %q", "a"), codes.AlreadyExists, ReasonConflict},
		{ModeConflict("no active holder"), codes.FailedPrecondition, ReasonModeConflict},
		{InUse("volume %s is published", "v"), codes.FailedPrecondition, ReasonInUse},
		{Unsupported("no acceptable device kind"), codes.FailedPrecondition, ReasonUnsupported},
		{SourceTooLarge("the disk is %d bytes", 2<<30), codes.InvalidArgument, ReasonSourceTooLarge},
		{InsufficientCapacity("the scratch disk of %d bytes does not fit", 1<<30), codes.ResourceExhausted, ReasonInsufficientCapacity},
		{Cancelled("attempt %s was cancelled", "a"), codes.FailedPrecondition, ReasonCancelled},
		{ExecutionStateLost("machine %s has no VMM", "m"), codes.FailedPrecondition, ReasonExecutionStateLost},
		{PromotionRequired("machine %s is a received target", "m"), codes.FailedPrecondition, ReasonPromotionRequired},
	}
	for _, tt := range tests {
		if got := status.Code(tt.err); got != tt.code {
			t.Errorf("%v: code %v, want %v", tt.err, got, tt.code)
		}
		if got := Reason(tt.err); got != tt.reason {
			t.Errorf("%v: reason %q, want %q", tt.err, got, tt.reason)
		}
	}
	if Reason(errors.New("plain")) != "" || Reason(status.Error(codes.Internal, "x")) != "" {
		t.Error("errors without ERI ErrorInfo must have no reason")
	}
}

// TestFailedVolumeReasons pins the wire values of the reasons a FAILED
// volume carries in VolumeInfo.reason: backends set them as strings.
func TestFailedVolumeReasons(t *testing.T) {
	for reason, want := range map[string]string{
		ReasonSourceTooLarge: "SOURCE_TOO_LARGE",
		ReasonSourceInvalid:  "SOURCE_INVALID",
	} {
		if reason != want {
			t.Errorf("reason %q, want %q", reason, want)
		}
	}
}

// TestInsufficientCapacityWire pins the wire value of INSUFFICIENT_CAPACITY:
// providers in other repositories answer it.
func TestInsufficientCapacityWire(t *testing.T) {
	if ReasonInsufficientCapacity != "INSUFFICIENT_CAPACITY" {
		t.Errorf("reason %q", ReasonInsufficientCapacity)
	}
}
