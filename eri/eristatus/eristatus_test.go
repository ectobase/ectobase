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
		{ReleaseRequired("holder %s", "a"), codes.FailedPrecondition, ReasonReleaseRequired},
		{ReleaseUnsure("holder %s", "a"), codes.FailedPrecondition, ReasonReleaseUnsure},
		{GenerationEnded("generation %s", "x"), codes.FailedPrecondition, ReasonGenerationEnded},
		{DelegationEnded("assignment %s ended", "a"), codes.FailedPrecondition, ReasonDelegationEnded},
		{NotDelegated("volume %s", "v"), codes.FailedPrecondition, ReasonNotDelegated},
		{DelegatedToAnother("volume %s", "v"), codes.FailedPrecondition, ReasonDelegatedToAnother},
		{DelegatedRangeNotCovered(1007, "up to %d", 7), codes.FailedPrecondition, ReasonDelegatedRangeNotCovered},
		{DelegatedRangeExceeded(1007, "epoch %d", 1008), codes.FailedPrecondition, ReasonDelegatedRangeExceeded},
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

// TestDelegationWire pins the wire values of the delegation refusals, and the
// range end two of them carry: providers in other repositories answer them.
func TestDelegationWire(t *testing.T) {
	for reason, want := range map[string]string{
		ReasonDelegationEnded:          "DELEGATION_ENDED",
		ReasonNotDelegated:             "NOT_DELEGATED",
		ReasonDelegatedToAnother:       "DELEGATED_TO_ANOTHER",
		ReasonDelegatedRangeNotCovered: "DELEGATED_RANGE_NOT_COVERED",
		ReasonDelegatedRangeExceeded:   "DELEGATED_RANGE_EXCEEDED",
	} {
		if reason != want {
			t.Errorf("reason %q, want %q", reason, want)
		}
	}
	for _, err := range []error{DelegatedRangeNotCovered(1007, "x"), DelegatedRangeExceeded(1007, "x")} {
		if n, ok := DelegatedUpToEpoch(err); !ok || n != 1007 {
			t.Errorf("DelegatedUpToEpoch(%v) = %d, %v", err, n, ok)
		}
		if got := info(err).GetMetadata()["up_to_epoch"]; got != "1007" {
			t.Errorf("%v: metadata up_to_epoch %q", err, got)
		}
	}
	for _, err := range []error{nil, errors.New("plain"), NotDelegated("x")} {
		if n, ok := DelegatedUpToEpoch(err); ok {
			t.Errorf("DelegatedUpToEpoch(%v) = %d", err, n)
		}
	}
}
