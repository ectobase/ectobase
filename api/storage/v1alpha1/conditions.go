// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// ConditionScheduled reports whether the volume scheduler placed the Volume on a VolumePool.
	ConditionScheduled = "Scheduled"
	// ReasonScheduled: the Volume is placed on a pool.
	ReasonScheduled = "Scheduled"
	// ReasonNoFit: no Ready pool offers the Volume's class, matches its
	// selector and has room for its size.
	ReasonNoFit = "NoFit"

	// ConditionReady reports, on a Volume, whether it is available on its
	// backend, and, on a VolumePool, whether its VolumeRuntime endpoint
	// passed its probe and contract check.
	ConditionReady = "Ready"
	// ReasonReady: the Volume is available, or the pool's endpoint passed its checks.
	ReasonReady = "Ready"
	// ReasonProvisioning: the volume is being created.
	ReasonProvisioning = "Provisioning"
	// ReasonConflict: the backend holds a conflicting volume.
	ReasonConflict = "Conflict"
	// ReasonInvalid: the backend rejected a request as invalid or unsupported,
	// the volumepoollet could not build one, or the class does not allow the
	// Volume to grow.
	ReasonInvalid = "Invalid"
	// ReasonClassNotFound: the Volume's VolumeClass does not exist.
	ReasonClassNotFound = "ClassNotFound"
	// ReasonEndpointsUnavailable: the pool's VolumeRuntime endpoint failed its
	// probe or contract check.
	ReasonEndpointsUnavailable = "EndpointsUnavailable"
)
