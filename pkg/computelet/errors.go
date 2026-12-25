// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
)

// Outcome is how the computelet reacts to a failed ERI call or an unbuildable request.
type Outcome int

const (
	// Transient (Unavailable, DeadlineExceeded, anything unknown): requeue
	// with backoff; conditions stay as they are.
	Transient Outcome = iota
	// Superseded (STALE_EPOCH, FENCED): Ready=False/Superseded, and no further
	// acquire or use calls for the instance. Releasing it is the lifecycle slice's.
	Superseded
	// Conflict (CONFLICT, MODE_CONFLICT): Ready=False/Conflict, retried after
	// the resync interval.
	Conflict
	// Invalid (InvalidArgument, UNSUPPORTED, ErrInvalid): Ready=False/Invalid,
	// not retried until the instance's generation changes.
	Invalid
	// NoFit (INSUFFICIENT_CAPACITY): the host cannot fit the machine, or a
	// device, now. A CreateMachine, or a Stage, for a machine the host does not
	// have rejects the copy (Ready=False/NoFit): the computelet releases what it
	// acquired, and the host scheduler binds the copy to another host. Any
	// other is Ready=False/InsufficientCapacity, retried after the resync
	// interval.
	NoFit
)

func (o Outcome) String() string {
	return [...]string{"Transient", "Superseded", "Conflict", "Invalid", "NoFit"}[o]
}

// Classify maps an error to its Outcome, by its ERI reason first, then by its
// gRPC code. Wrapped gRPC errors are unwrapped.
func Classify(err error) Outcome {
	if errors.Is(err, ErrInvalid) {
		return Invalid
	}
	switch eristatus.Reason(err) {
	case eristatus.ReasonStaleEpoch, eristatus.ReasonFenced:
		return Superseded
	case eristatus.ReasonConflict, eristatus.ReasonModeConflict:
		return Conflict
	case eristatus.ReasonInsufficientCapacity:
		return NoFit
	case eristatus.ReasonUnsupported:
		return Invalid
	}
	if status.Code(err) == codes.InvalidArgument {
		return Invalid
	}
	return Transient
}

// Reason is the Ready condition reason an outcome sets; Transient sets none.
func (o Outcome) Reason() string {
	switch o {
	case Superseded:
		return runtimev1alpha1.ReasonSuperseded
	case Conflict:
		return runtimev1alpha1.ReasonConflict
	case NoFit:
		return runtimev1alpha1.ReasonInsufficientCapacity
	case Invalid:
		return runtimev1alpha1.ReasonInvalid
	default:
		return ""
	}
}
