// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

// LocalObjectReference references an object by name.
type LocalObjectReference struct {
	Name string
}

// AccessMode is how a Volume may be attached.
type AccessMode string

const (
	// AccessModeSingleWriter: at most one live Machine attaches the Volume.
	// It is the only mode; an empty access mode means it.
	AccessModeSingleWriter AccessMode = "SingleWriter"
)

// EffectiveAccessMode is m, or SingleWriter when m is empty.
func EffectiveAccessMode(m AccessMode) AccessMode {
	if m == "" {
		return AccessModeSingleWriter
	}
	return m
}

// VolumePhase is a Volume's progress through its volumeprovider. An empty
// phase means Pending.
type VolumePhase string

const (
	VolumePhasePending      VolumePhase = "Pending"
	VolumePhaseProvisioning VolumePhase = "Provisioning"
	VolumePhaseAvailable    VolumePhase = "Available"
	VolumePhaseFailed       VolumePhase = "Failed"
)
