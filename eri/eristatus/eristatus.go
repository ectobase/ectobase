// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package eristatus builds and inspects ERI errors: gRPC statuses carrying a
// google.rpc.ErrorInfo in the ERI domain. Callers branch on Reason, never on
// message text.
package eristatus

import (
	"fmt"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Domain is the ErrorInfo domain of ERI errors.
const Domain = "eri.ectobase.dev"

// ERI error reasons.
const (
	ReasonStaleEpoch   = "STALE_EPOCH"
	ReasonFenced       = "FENCED"
	ReasonConflict     = "CONFLICT"
	ReasonModeConflict = "MODE_CONFLICT"
	// ReasonInUse: the object still has holders, e.g. DeleteVolume of a
	// published volume (ERI spec §7.6).
	ReasonInUse = "IN_USE"
	// ReasonUnsupported: the server can satisfy none of the request's
	// acceptable options, e.g. NetworkPlugin.Attach with no device kind it can
	// plumb (ERI spec §7.6), or CreateVolume with a source of a kind the
	// VolumeRuntime does not import.
	ReasonUnsupported = "UNSUPPORTED"
	// ReasonSourceTooLarge: a volume's source is larger than the volume,
	// with code InvalidArgument from CreateVolume, or as the reason of a
	// FAILED volume when the import found it out.
	ReasonSourceTooLarge = "SOURCE_TOO_LARGE"
	// ReasonSourceInvalid: a volume's source is not an acceptable disk
	// artifact: malformed, unsafe (e.g. it references files outside
	// itself), or inconsistent with its annotations. It is the reason of a
	// FAILED volume, as the backend finds it out by reading the pulled
	// source; a source the backend cannot read at all is a pull failure,
	// not SOURCE_INVALID.
	ReasonSourceInvalid = "SOURCE_INVALID"
	// ReasonInsufficientCapacity: the host cannot fit the machine, or the
	// device, now: a full scratch filesystem, memory it cannot reserve. Its
	// code is ResourceExhausted, and nothing was created or attached.
	// Answered by CreateMachine, the manager places the machine on another
	// host; by AttachInterface or AttachVolume, it reports it and retries.
	ReasonInsufficientCapacity = "INSUFFICIENT_CAPACITY"
	// ReasonCancelled: MachineRuntime.Migrate of an attempt that
	// CancelMigration cancelled (its tombstone). Its code is
	// FailedPrecondition; the attempt never transfers the machine.
	ReasonCancelled = "CANCELLED"
	// ReasonExecutionStateLost: MachineRuntime.Promote of a machine whose
	// execution state is definitively gone (its VMM ended or holds no VM).
	// Its code is FailedPrecondition; the promotion never succeeds.
	ReasonExecutionStateLost = "EXECUTION_STATE_LOST"
	// ReasonPromotionRequired: MachineRuntime.UpdatePower, either value, of a
	// received migration target (receive state RECEIVED_PAUSED or PROMOTING).
	// Its code is FailedPrecondition; only Promote (resume) or DeleteMachine
	// (discard) leaves the received state.
	ReasonPromotionRequired = "PROMOTION_REQUIRED"
	// The host-scoped refusals (core.HostIncarnation), each with code
	// FailedPrecondition and definitive for the request: the attachment's
	// committed binding names another host or none (HOST_NOT_AUTHORIZED),
	// or this host's name with another UID (STALE_HOST_INCARNATION); the
	// provider is not Ready for the host (PROVIDER_NOT_READY); an open
	// integrity incident covers the volume, the host with the provider, or
	// the provider (INTEGRITY_INCIDENT).
	ReasonHostNotAuthorized    = "HOST_NOT_AUTHORIZED"
	ReasonStaleHostIncarnation = "STALE_HOST_INCARNATION"
	ReasonProviderNotReady     = "PROVIDER_NOT_READY"
	ReasonIntegrityIncident    = "INTEGRITY_INCIDENT"
	// The binding-revision refusals of VolumeRuntime.AuthorizeHost, each with
	// code FailedPrecondition; the authorization on record stands.
	// STALE_BINDING_REVISION: a newer binding of the attachment is on
	// record; the request is never repeated. BINDING_REVISION_CONFLICT: the
	// revision is on record for another host or intent, which no correct
	// caller asks; never repeated. PREVIOUS_BINDING_NOT_REVOKED: the
	// revision is newer, but the previous binding's credential is not
	// revoked, or its sessions are not excluded, yet; the caller repeats it.
	ReasonStaleBindingRevision      = "STALE_BINDING_REVISION"
	ReasonBindingRevisionConflict   = "BINDING_REVISION_CONFLICT"
	ReasonPreviousBindingNotRevoked = "PREVIOUS_BINDING_NOT_REVOKED"
)

// New returns a gRPC error with code and an ERI ErrorInfo carrying reason.
func New(code codes.Code, reason, format string, args ...any) error {
	st := status.New(code, fmt.Sprintf(format, args...))
	if withInfo, err := st.WithDetails(&errdetails.ErrorInfo{Domain: Domain, Reason: reason}); err == nil {
		st = withInfo
	}
	return st.Err()
}

// StaleEpoch rejects a request whose epoch is below the subject's active epoch.
func StaleEpoch(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonStaleEpoch, format, args...)
}

// Fenced rejects a request whose epoch is at or below the subject's fence.
func Fenced(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonFenced, format, args...)
}

// Conflict rejects a request that contradicts an existing holder.
func Conflict(format string, args ...any) error {
	return New(codes.AlreadyExists, ReasonConflict, format, args...)
}

// ModeConflict rejects a request whose grant mode is not allowed in the subject's state.
func ModeConflict(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonModeConflict, format, args...)
}

// InUse rejects a request because the object still has holders.
func InUse(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonInUse, format, args...)
}

// Unsupported rejects a request none of whose acceptable options the server supports.
func Unsupported(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonUnsupported, format, args...)
}

// SourceTooLarge rejects a CreateVolume whose source does not fit the volume.
func SourceTooLarge(format string, args ...any) error {
	return New(codes.InvalidArgument, ReasonSourceTooLarge, format, args...)
}

// InsufficientCapacity rejects a request the host cannot fit now.
func InsufficientCapacity(format string, args ...any) error {
	return New(codes.ResourceExhausted, ReasonInsufficientCapacity, format, args...)
}

// Cancelled refuses a Migrate of an attempt that was cancelled.
func Cancelled(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonCancelled, format, args...)
}

// ExecutionStateLost refuses a Promote of a machine whose execution state
// is gone.
func ExecutionStateLost(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonExecutionStateLost, format, args...)
}

// PromotionRequired refuses an UpdatePower of a received migration target.
func PromotionRequired(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonPromotionRequired, format, args...)
}

// Reason returns the ERI reason err carries, or "" if it carries none.
func Reason(err error) string {
	st, ok := status.FromError(err)
	if !ok {
		return ""
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Domain == Domain {
			return info.Reason
		}
	}
	return ""
}
