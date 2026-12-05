// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// ConditionScheduled reports whether the scheduler placed the instance on a pool.
	ConditionScheduled = "Scheduled"

	// ReasonScheduled: the instance was placed on a pool.
	ReasonScheduled = "Scheduled"
	// ReasonUnschedulable: no pool satisfies the instance's constraints.
	ReasonUnschedulable = "Unschedulable"

	// ConditionDelivered reports whether a broker delivered the instance to its pool cluster.
	ConditionDelivered = "Delivered"
	// ReasonDelivered: the instance and its grants are in the pool cluster.
	ReasonDelivered = "Delivered"
)
