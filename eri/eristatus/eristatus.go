// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package eristatus builds and inspects ERI errors: gRPC statuses carrying a
// google.rpc.ErrorInfo in the ERI domain. Callers branch on Reason, never on
// message text.
package eristatus

import (
	"fmt"
	"strconv"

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
	// published volume (ERI spec §7.6), or a cell's Publish, AuthorizeHost or
	// Commit while a holder at a lower epoch is neither released nor fenced
	// (core.Delegation).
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
	// ReasonGenerationEnded: the provider has ended the host generation that an
	// AuthorizeHost, a Commit or a volume's Promote is of (core.HostIncarnation).
	// Its code is FailedPrecondition. It is proof that the generation is over: a
	// provider refuses only names it has on record as ended.
	ReasonGenerationEnded = "GENERATION_ENDED"
	// ReasonHostAddressesRequired: VolumeRuntime.Fence of a lost host
	// (host_exclusion_required) whose exclusion the backend cannot establish
	// without an address of it. Its code is FailedPrecondition; the holders
	// are fenced, and only the confirmation is missing.
	ReasonHostAddressesRequired = "HOST_ADDRESSES_REQUIRED"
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
	// The release refusals of VolumeRuntime, each with code
	// FailedPrecondition; none changes anything.
	// RELEASE_REQUIRED: a holder is neither released by its host nor fenced:
	// Unpublish of it without a valid statement, or Promote, AuthorizeHost
	// or the end of a delegation while it is there. The call is repeated with
	// the statement, or after a Fence.
	// RELEASE_UNSURE: the host let go, and does not know whether every
	// write arrived. No better statement follows: only a Fence ends the
	// holder. A backend may keep that doubt on record, and refuse the next
	// holder's AuthorizeHost and Promote with it.
	ReasonReleaseRequired = "RELEASE_REQUIRED"
	ReasonReleaseUnsure   = "RELEASE_UNSURE"
	// The delegation refusals (core.Delegation), each with code
	// FailedPrecondition; none changes anything.
	// DELEGATION_ENDED: the delegation the call is made under is over: it
	// was revoked, or its grant released. It never becomes active again, so
	// the call is never repeated.
	// NOT_DELEGATED: a cell's call on a subject no delegation is on record
	// for. The call is repeated only once Delegate was answered.
	// DELEGATED_TO_ANOTHER: an active delegation is on record and the call is
	// not made under it: another cell's or assignment's, or central's own. It
	// does not say whose.
	// DELEGATED_RANGE_NOT_COVERED: central's Fence ends within the active
	// delegation, at its base_epoch or above but short of its end; nothing was
	// fenced. DelegatedUpToEpoch is the end a Fence must reach. One that ends
	// below base_epoch is answered as without a delegation.
	// DELEGATED_RANGE_EXCEEDED: a cell's call above the epochs its delegation
	// has for it (DelegatedUpToEpoch): the range is used up, and only a new
	// delegation has more.
	ReasonDelegationEnded          = "DELEGATION_ENDED"
	ReasonNotDelegated             = "NOT_DELEGATED"
	ReasonDelegatedToAnother       = "DELEGATED_TO_ANOTHER"
	ReasonDelegatedRangeNotCovered = "DELEGATED_RANGE_NOT_COVERED"
	ReasonDelegatedRangeExceeded   = "DELEGATED_RANGE_EXCEEDED"
)

// metadataUpToEpoch is the ErrorInfo metadata key of DelegatedUpToEpoch.
const metadataUpToEpoch = "up_to_epoch"

// New returns a gRPC error with code and an ERI ErrorInfo carrying reason.
func New(code codes.Code, reason, format string, args ...any) error {
	return newWith(code, reason, nil, format, args...)
}

func newWith(code codes.Code, reason string, metadata map[string]string, format string, args ...any) error {
	st := status.New(code, fmt.Sprintf(format, args...))
	if withInfo, err := st.WithDetails(&errdetails.ErrorInfo{Domain: Domain, Reason: reason, Metadata: metadata}); err == nil {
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

// ReleaseRequired refuses a call while a holder is neither released nor
// fenced.
func ReleaseRequired(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonReleaseRequired, format, args...)
}

// ReleaseUnsure refuses a release whose statement is UNSURE.
func ReleaseUnsure(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonReleaseUnsure, format, args...)
}

// GenerationEnded refuses a call of a host generation the provider has ended.
func GenerationEnded(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonGenerationEnded, format, args...)
}

// DelegationEnded refuses a call under a delegation that is over.
func DelegationEnded(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonDelegationEnded, format, args...)
}

// NotDelegated refuses a cell's call on a subject without a delegation.
func NotDelegated(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonNotDelegated, format, args...)
}

// DelegatedToAnother refuses a call not made under the subject's active
// delegation. A cell may read the message: it names no cell or assignment.
func DelegatedToAnother(format string, args ...any) error {
	return New(codes.FailedPrecondition, ReasonDelegatedToAnother, format, args...)
}

// DelegatedRangeNotCovered refuses central's Fence that ends within the
// active delegation, short of its last epoch, upTo.
func DelegatedRangeNotCovered(upTo int64, format string, args ...any) error {
	return newWith(codes.FailedPrecondition, ReasonDelegatedRangeNotCovered, upToEpoch(upTo), format, args...)
}

// DelegatedRangeExceeded refuses a cell's call above its delegation's
// epochs, whose last is upTo.
func DelegatedRangeExceeded(upTo int64, format string, args ...any) error {
	return newWith(codes.FailedPrecondition, ReasonDelegatedRangeExceeded, upToEpoch(upTo), format, args...)
}

func upToEpoch(n int64) map[string]string {
	return map[string]string{metadataUpToEpoch: strconv.FormatInt(n, 10)}
}

// Reason returns the ERI reason err carries, or "" if it carries none.
func Reason(err error) string {
	return info(err).GetReason()
}

// DelegatedUpToEpoch returns the last epoch of the delegation a
// DELEGATED_RANGE_NOT_COVERED or DELEGATED_RANGE_EXCEEDED names, and false if
// err names none.
func DelegatedUpToEpoch(err error) (int64, bool) {
	n, perr := strconv.ParseInt(info(err).GetMetadata()[metadataUpToEpoch], 10, 64)
	return n, perr == nil
}

// info returns the ERI ErrorInfo err carries, nil if it carries none.
func info(err error) *errdetails.ErrorInfo {
	st, ok := status.FromError(err)
	if !ok {
		return nil
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Domain == Domain {
			return info
		}
	}
	return nil
}
