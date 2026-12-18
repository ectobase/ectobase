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
	// the volumeprovider could not build one, or the class does not allow the
	// Volume to grow.
	ReasonInvalid = "Invalid"
	// ReasonClassNotFound: the Volume's VolumeClass does not exist.
	ReasonClassNotFound = "ClassNotFound"
	// ReasonEndpointsUnavailable: the pool's VolumeRuntime endpoint failed its
	// probe or contract check.
	ReasonEndpointsUnavailable = "EndpointsUnavailable"
	// ReasonImporting: the volume is being populated from its source.
	ReasonImporting = "Importing"
	// ReasonSourceTooLarge: the source's disk is larger than the Volume. The
	// Volume is Failed; delete it and create it again with a larger size.
	ReasonSourceTooLarge = "SourceTooLarge"
	// ReasonSourceInvalid: the Volume's pool does not import its source's
	// kind. The phase is kept, and the volumeprovider tries again.
	ReasonSourceInvalid = "SourceInvalid"
	// ReasonSourceRejected: the backend pulled the source and rejected it as
	// no acceptable disk: malformed, unsafe (e.g. it references files
	// outside itself), or inconsistent with its annotations. The Volume is
	// Failed; delete it and create it again from another source.
	ReasonSourceRejected = "SourceRejected"
	// ReasonSourcePullFailed: the source could not be pulled. With phase
	// Failed, the backend gave up on the import; otherwise the pull Secret
	// does not give the credentials, and the volumeprovider tries again.
	ReasonSourcePullFailed = "SourcePullFailed"
)
