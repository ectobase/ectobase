// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// LocalObjectReference references an object by name.
type LocalObjectReference struct {
	Name string `json:"name"`
}

// AccessMode is how a Volume may be attached.
type AccessMode string

const (
	// AccessModeSingleWriter: at most one live Machine attaches the Volume.
	// It is the only mode; an empty access mode means it.
	AccessModeSingleWriter AccessMode = "SingleWriter"
)

// VolumePhase is a Volume's progress through its volumeprovider. An empty
// phase means Pending.
type VolumePhase string

const (
	// VolumePhasePending: the Volume is not provisioned yet.
	VolumePhasePending VolumePhase = "Pending"
	// VolumePhaseProvisioning: the volumeprovider is creating the volume.
	VolumePhaseProvisioning VolumePhase = "Provisioning"
	// VolumePhaseAvailable: the volume exists and can be attached.
	VolumePhaseAvailable VolumePhase = "Available"
	// VolumePhaseFailed: the backend rejected the volume. It stays on its pool.
	VolumePhaseFailed VolumePhase = "Failed"
)

// VolumePoolCapabilityOCIDisk is the VolumePool capability of a pool whose
// backend imports Volumes from OCI disk artifacts: a Volume with a source
// needs it.
const VolumePoolCapabilityOCIDisk = "oci-disk"

// VolumePoolCapabilityWriterHandoff is the VolumePool capability of a pool
// whose VolumeRuntime advertises eri.ectobase.dev/volume-writer-handoff: only
// a Volume of such a pool may be held from two hosts by a live migration,
// and only when its VolumeClass allows it too (cell allocation and fencing
// design §4.24).
const VolumePoolCapabilityWriterHandoff = "writer-handoff"

// VolumePoolCapabilityDelegation is the VolumePool capability of a pool
// whose VolumeRuntime advertises eri.ectobase.dev/delegation: a Machine that
// its cell recovers by itself has its volumes on such pools only.
const VolumePoolCapabilityDelegation = "delegation"
