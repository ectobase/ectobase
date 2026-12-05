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
)
