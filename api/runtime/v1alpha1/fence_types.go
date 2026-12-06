// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// FenceReason is why an epoch is fenced.
type FenceReason string

const (
	// FenceReasonHostLost: the instance's host is lost (its pool asked).
	FenceReasonHostLost FenceReason = "HostLost"
	// FenceReasonPoolLost: the instance's pool is lost.
	FenceReasonPoolLost FenceReason = "PoolLost"
	// FenceReasonManual: an operator asked, by annotation.
	FenceReasonManual FenceReason = "Manual"
	// FenceReasonMigration: an offline migration fences the stopped source.
	FenceReasonMigration FenceReason = "Migration"
)

// FenceEnforcerPhase is how far one enforcer got with a Fence.
type FenceEnforcerPhase string

const (
	// FenceEnforcerEnforced: every backend call the enforcer owed succeeded.
	FenceEnforcerEnforced FenceEnforcerPhase = "Enforced"
	// FenceEnforcerFailed: a backend refused; the enforcer retries.
	FenceEnforcerFailed FenceEnforcerPhase = "Failed"
)

// FenceSpec lists what to cut off at the shared backends for one epoch of
// one Machine: one Fence per instance epoch, each entry mapping onto an ERI
// fence verb (subject, up_to_epoch). It is immutable, and never fences
// beyond what the epoch's own grants held.
type FenceSpec struct {
	MachineRef MachineReference `json:"machineRef"`
	// Epoch is the fenced machine epoch.
	Epoch  int64       `json:"epoch"`
	Reason FenceReason `json:"reason"`
	// Network fences the Machine's interfaces up to Epoch.
	// +optional
	Network *FenceNetwork `json:"network,omitempty"`
	// Volumes fences each volume the epoch held, up to the volume epoch of
	// the epoch's attachment of it: one entry per volume and pool, as a
	// volume moved between pools may have an attachment in each.
	// +optional
	// +listType=atomic
	Volumes []FenceVolume `json:"volumes,omitempty"`
	// Enforcers must each report Enforced before the Fence is Complete: a
	// network grant's provider label, and volumepool/<pool> per volume pool.
	// +optional
	// +listType=set
	Enforcers []string `json:"enforcers,omitempty"`
}

// FenceNetwork is the network part of a Fence: subjects {machineUID,
// interface}, fenced up to UpToEpoch.
type FenceNetwork struct {
	MachineUID types.UID `json:"machineUID"`
	UpToEpoch  int64     `json:"upToEpoch"`
	// +optional
	// +listType=set
	Interfaces []string `json:"interfaces,omitempty"`
}

// FenceVolume is one volume of a Fence.
type FenceVolume struct {
	VolumeUID types.UID `json:"volumeUID"`
	UpToEpoch int64     `json:"upToEpoch"`
	// Pool is the VolumePool whose volumepoollet enforces it.
	Pool string `json:"pool"`
}

// FenceStatus is reported by the enforcers and the lifecycle controller.
type FenceStatus struct {
	// Enforcers holds one entry per enforcer; each enforcer applies only its
	// own, under its own field manager (FenceEnforcerFieldManager).
	// +optional
	// +listType=map
	// +listMapKey=name
	Enforcers []FenceEnforcerStatus `json:"enforcers,omitempty"`
	// Conditions holds Complete, written by the lifecycle controller once
	// every enforcer in spec.enforcers reported Enforced.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// FenceEnforcerStatus is one enforcer's report.
type FenceEnforcerStatus struct {
	Name  string             `json:"name"`
	Phase FenceEnforcerPhase `json:"phase"`
	// +optional
	Message string `json:"message,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Fence cuts one epoch of one Machine off at the shared backends. It lives in
// central only, is named <machine>.e<epoch>, and is owned by the Machine.
type Fence struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FenceSpec   `json:"spec,omitempty"`
	Status FenceStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// FenceList is a list of Fence objects.
type FenceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Fence `json:"items"`
}
