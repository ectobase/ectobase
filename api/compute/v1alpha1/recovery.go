// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "github.com/ectobase/ectobase/api/compute"

const (
	// ConditionRecovery reports, on a Machine, the lifecycle controller's
	// recovery of its current epoch: from a lost host or cell, or from the end
	// of its machine on a host that is alive.
	ConditionRecovery = "Recovery"
	// ReasonFencing: the epoch's Fence waits for its enforcers.
	ReasonFencing = "Fencing"
	// ReasonFenceFailed: an enforcer reported Failed; the controller keeps
	// waiting for it.
	ReasonFenceFailed = "FenceFailed"
	// ReasonAwaitingOperator: nothing moves the Machine on by itself, only the
	// compute.ectobase.dev/recover annotation, or what the message names.
	ReasonAwaitingOperator = "AwaitingOperator"
	// ReasonHostFencingUnavailable: the Machine's host is lost, and a network of it
	// cannot cut off a lost host (NetworkPlugin status.capabilities), which the class
	// requires (hostFencing). The VM may still run there, so the epoch goes on once the
	// host is back, or on an operator's order; the message names both.
	ReasonHostFencingUnavailable = "HostFencingUnavailable"
	// ReasonHostsLost: the Machine's host is lost, and with it more than half of the
	// cell's hosts, so the cell recovers nothing: that looks more like a fault of its
	// network. It goes on by itself when hosts come back, and the message names the
	// operator's ways out.
	ReasonHostsLost = "HostsLost"
	// ReasonReleasing: the epoch has ended for good (status.release), and the
	// Machine waits until its hosts let go of its volumes and interfaces.
	ReasonReleasing = "Releasing"
	// ReasonAdvancing: the epoch is fenced, or released, and the Machine moved
	// to the next.
	ReasonAdvancing = "Advancing"
	// ReasonBackingOff: the epoch has ended, but the Machine advanced moments
	// ago and its new epochs keep getting lost: the controller waits out the
	// Machine's advance backoff before it moves to the next epoch.
	ReasonBackingOff = "BackingOff"
	// ReasonRecovered (True): the Machine runs at the epoch it moved to.
	ReasonRecovered = "Recovered"

	// ReasonAwaitingExclusion: the epoch's cell is Lost, and nothing fences
	// or recovers the Machine until an operator confirms that the cell's
	// execution is excluded, for that loss (AnnotationExclusionConfirmed on
	// the ComputeCell).
	ReasonAwaitingExclusion = "AwaitingExclusion"

	// ConditionLost reports, on a ComputeCell, that central declared the
	// cell lost: its heartbeat Lease carries the loss marker
	// (AnnotationCellLost), which the CellReconciler wrote once the Lease
	// stayed expired longer than the cell grace period. The condition is
	// the marker's projection: its message names the loss ID (LossID), its
	// lastTransitionTime is the declaration's. Only the operator's
	// readmission (AnnotationReadmit) clears it.
	ConditionLost = "Lost"
	// ReasonLeaseExpired: the Lease was not renewed in time.
	ReasonLeaseExpired = "LeaseExpired"

	// AnnotationCellLost, on a cell's heartbeat Lease, is central's
	// declaration of the cell's loss: a UUID, the loss ID. The
	// CellReconciler writes it by an update conditional on the
	// resourceVersion it saw the Lease expired at, so a renewal that
	// commits first wins. The broker reads it in every renewal's response:
	// it revokes the cell's execution authority and keeps it revoked.
	AnnotationCellLost = "compute.ectobase.dev/lost"
	// AnnotationCellLostAt, beside AnnotationCellLost, is when the loss was
	// declared (RFC 3339, the controller manager's clock): diagnostics, and
	// the Lost condition's lastTransitionTime.
	AnnotationCellLostAt = "compute.ectobase.dev/lost-at"
	// AnnotationCellReadmitted, on a cell's heartbeat Lease, is the loss ID
	// central readmitted the cell from, written as it removes the loss
	// marker. Only a renewal response that shows it for the loss the
	// broker recorded restores the cell's execution authority: a renewal
	// that was answered before the loss never does.
	AnnotationCellReadmitted = "compute.ectobase.dev/readmitted"
	// AnnotationExclusionConfirmed, on a ComputeCell, is the operator's
	// confirmation that nothing executes in the cell any more, for the loss
	// it names: the loss ID of the cell's current Lost. Until it names the
	// current loss, the lifecycle controller fences and recovers nothing
	// placed on the cell. Only operators write a ComputeCell's metadata.
	AnnotationExclusionConfirmed = "compute.ectobase.dev/exclusion-confirmed"
	// AnnotationReadmit, on a ComputeCell, is the operator's readmission of
	// the cell from the loss it names: the CellReconciler then removes the
	// Lease's loss marker and clears Lost, once no Machine whose current
	// epoch is on the cell has a Fence in progress. An ID of an earlier
	// loss does nothing.
	AnnotationReadmit = "compute.ectobase.dev/readmit"
	// AnnotationCellLeaseDurationMax, on a cell's heartbeat Lease, is the
	// longest Lease duration central trusts (the controller manager's
	// --cell-lease-duration-max), in whole seconds, which the CellReconciler
	// keeps there. The broker reads it in every renewal's response and grants
	// execution authority for no longer than it, whatever its own
	// --heartbeat-duration, and for nothing while it is missing: central
	// counts a longer Lease as only this long.
	AnnotationCellLeaseDurationMax = "compute.ectobase.dev/lease-duration-max"

	// AnnotationRecover on a Machine asks the lifecycle controller to recover
	// it away from the epoch its value names, a positive integer without
	// leading zeros. Setting or changing it takes the RBAC verb recover on the
	// Machine, an operator's.
	// It is ignored once status.epoch is past that epoch.
	AnnotationRecover = compute.AnnotationRecover
	// AnnotationReschedule on a Machine asks for a new place for it. Its value is
	// any text, and each value asks once (status.reschedule); a new one asks
	// again. From a host that works the Machine migrates, live if it can. For one
	// whose host is lost while its cell holds every recovery back
	// (ReasonHostsLost), it is the operator's go-ahead: the host is cut off, and
	// every Machine on it is recovered. It never cuts off a host that works.
	// Setting or changing it takes the RBAC verb recover, as AnnotationRecover
	// does.
	AnnotationReschedule = compute.AnnotationReschedule
)
