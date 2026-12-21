// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "github.com/ectobase/ectobase/api/compute"

const (
	// ConditionRecovery reports, on a Machine, the lifecycle controller's
	// recovery of its current epoch from a lost host or cell.
	ConditionRecovery = "Recovery"
	// ReasonFencing: the epoch's Fence waits for its enforcers.
	ReasonFencing = "Fencing"
	// ReasonFenceFailed: an enforcer reported Failed; the controller keeps
	// waiting for it.
	ReasonFenceFailed = "FenceFailed"
	// ReasonAwaitingOperator: the recovery policy waits for the
	// compute.ectobase.dev/recover annotation.
	ReasonAwaitingOperator = "AwaitingOperator"
	// ReasonAdvancing: the epoch is fenced and the Machine moved to the next.
	ReasonAdvancing = "Advancing"
	// ReasonBackingOff: the epoch is fenced, but the Machine advanced moments
	// ago and its new epochs keep getting lost: the controller waits out the
	// Machine's advance backoff before it moves to the next epoch.
	ReasonBackingOff = "BackingOff"
	// ReasonInstanceGone: the epoch is fenced, but its instance was deleted
	// after its Fence, and the recovery policy with it: only the
	// compute.ectobase.dev/recover annotation moves the Machine on.
	ReasonInstanceGone = "InstanceGone"
	// ReasonRecovered (True): the Machine runs at the epoch it moved to.
	ReasonRecovered = "Recovered"

	// ConditionLost reports, on a ComputeCell, that its broker's heartbeat
	// Lease stayed expired longer than the cell grace period. Only an
	// operator clears it.
	ConditionLost = "Lost"
	// ReasonLeaseExpired: the Lease was not renewed in time.
	ReasonLeaseExpired = "LeaseExpired"

	// AnnotationRecover on a Machine asks the lifecycle controller to recover
	// it away from the epoch its value names, a positive integer without
	// leading zeros, whatever the recovery policy.
	// It is ignored once status.epoch is past that epoch.
	AnnotationRecover = compute.AnnotationRecover
)
