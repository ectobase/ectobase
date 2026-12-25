// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// FenceReason is why an epoch is fenced.
type FenceReason string

const (
	FenceReasonHostLost FenceReason = "HostLost"
	FenceReasonCellLost FenceReason = "CellLost"
	FenceReasonManual   FenceReason = "Manual"
	// FenceReasonReleaseUnsure: the epoch was given up, and its living host does not know
	// whether every write arrived, or where its guest is.
	FenceReasonReleaseUnsure FenceReason = "ReleaseUnsure"
)

// FenceEnforcerPhase is how far one enforcer got with a Fence.
type FenceEnforcerPhase string

const (
	FenceEnforcerEnforced FenceEnforcerPhase = "Enforced"
	FenceEnforcerFailed   FenceEnforcerPhase = "Failed"
)

// FenceSpec lists what to cut off at the shared backends for one epoch of
// one Machine. It is immutable, but that HostExclusionRequired and CellLost may be
// set later.
type FenceSpec struct {
	MachineRef MachineReference
	// Epoch is the fenced machine epoch.
	Epoch  int64
	Reason FenceReason
	// BurnedUpToEpoch, when set, is above Epoch: the highest epoch a
	// migration attempt of the Machine took (its lastAttemptEpoch when the
	// Fence was made). The Fence covers the grants of those burned epochs
	// too, and fences no network above it.
	BurnedUpToEpoch int64
	// DelegatedUpToEpoch, when set, is the end of the range delegated after
	// Epoch: central's Fence of an assignment covers the whole range, for the
	// network and for each volume, and ends the delegation at every backend.
	DelegatedUpToEpoch int64
	// AssignmentRef is set on every Fence of a delegated Machine. With
	// DelegatedUpToEpoch the Fence is central's, of that assignment: every
	// backend records its delegation as ended, also one that never knew it.
	// Without, it is a cell's, of one execution of the assignment, and never
	// ends the delegation.
	AssignmentRef *AssignmentReference
	// Network fences the Machine's interfaces up to Epoch, or up to a burned
	// epoch's, at most BurnedUpToEpoch.
	Network *FenceNetwork
	// Volumes fences each volume the epoch held up to the volume epoch of
	// its attachment: one entry per volume and pool.
	Volumes []FenceVolume
	// Enforcers must each report Enforced before the Fence is Complete.
	Enforcers []string
	// HostAddresses are the storage-network addresses of the lost host the
	// epoch ran on: set for HostLost and CellLost, and for Manual when the
	// operator recovers an epoch whose host is lost; never for a live host.
	HostAddresses []string
	// HostExclusionRequired is set when the host the epoch ran on is lost and
	// nobody vouched for its exclusion (HostLost, and Manual for a lost host),
	// whether or not an address of it is known. An enforcer that cannot tell
	// that the host is cut off then does not report Enforced, until an operator
	// confirms the exclusion on the Fence (AnnotationHostExclusionConfirmed). A Manual
	// one also requires it of a host that is not known to be lost, if an interface requires
	// host fencing and its network does not cut off the interface itself.
	// +optional
	HostExclusionRequired bool
	// CellLost is set by central when every cell that the fenced epochs ran in is
	// Lost and an operator confirmed the exclusion of each.
	CellLost bool
}

// FenceNetwork is the network part of a Fence.
type FenceNetwork struct {
	MachineUID types.UID
	UpToEpoch  int64
	Interfaces []string
	// Plugins says, per network plugin (an enforcer of the Fence: a network
	// provider's enforcer is its plugin name), which of Interfaces its
	// networkprovider fences: each interface belongs to every plugin with a
	// grant on it, at least one. Unset, every network enforcer fences every
	// interface.
	Plugins []FenceNetworkPlugin
}

// FenceNetworkPlugin is the interfaces of a Fence one network plugin's
// networkprovider fences.
type FenceNetworkPlugin struct {
	Plugin     string
	Interfaces []string
}

// FenceVolume is one volume of a Fence.
type FenceVolume struct {
	VolumeUID types.UID
	UpToEpoch int64
	// Pool is the VolumePool whose volumeprovider enforces it.
	Pool string
}

// FenceStatus is reported by the enforcers and the lifecycle controller.
type FenceStatus struct {
	// Enforcers holds one entry per enforcer, each applied by that enforcer.
	Enforcers []FenceEnforcerStatus
	// Conditions holds Complete, written by the lifecycle controller.
	Conditions []metav1.Condition
}

// FenceEnforcerStatus is one enforcer's report.
type FenceEnforcerStatus struct {
	Name    string
	Phase   FenceEnforcerPhase
	Message string
	// ObservedGeneration is the metadata.generation of the Fence that the enforcer
	// read and acted on: the number of the Fence's spec, not a host's generation.
	ObservedGeneration int64
}

// EntryCounts reports whether an enforcer's entry with observed is about the present
// spec of a Fence whose metadata.generation is generation. An entry without a number
// is about none.
func EntryCounts(observed, generation int64) bool {
	return observed != 0 && observed == generation
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Fence cuts one epoch of one Machine off at the shared backends.
type Fence struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   FenceSpec
	Status FenceStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// FenceList is a list of Fence objects.
type FenceList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []Fence
}
