// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// FenceReason is why an epoch is fenced. An epoch whose host is alive is
// released by that host, and gets no Fence unless an operator asks for one.
type FenceReason string

const (
	// FenceReasonHostLost: the instance's host is lost (its cell asked).
	FenceReasonHostLost FenceReason = "HostLost"
	// FenceReasonCellLost: the instance's cell is lost.
	FenceReasonCellLost FenceReason = "CellLost"
	// FenceReasonManual: an operator asked, by annotation.
	FenceReasonManual FenceReason = "Manual"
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
// fence verb (subject, up_to_epoch). It never fences beyond what the epoch's own
// grants held, and is immutable, but for the lost hosts it names (LostHosts,
// CellLost): there it may name more.
type FenceSpec struct {
	MachineRef MachineReference `json:"machineRef"`
	// Epoch is the fenced machine epoch.
	Epoch  int64       `json:"epoch"`
	Reason FenceReason `json:"reason"`
	// BurnedUpToEpoch, when set, is above Epoch: the highest epoch a
	// migration attempt of the Machine took (its status.migration.
	// lastAttemptEpoch when the Fence was made), never handed out again. The
	// Fence covers the grants of those burned epochs too, a migration target
	// a recovery cut short above all, and fences no network above it.
	// +optional
	BurnedUpToEpoch int64 `json:"burnedUpToEpoch,omitempty"`
	// DelegatedUpToEpoch, when set, is the end of the range delegated after
	// Epoch: central's Fence of an assignment covers the whole range, for the
	// network and for each volume, and ends the delegation at every backend.
	// +optional
	DelegatedUpToEpoch int64 `json:"delegatedUpToEpoch,omitempty"`
	// AssignmentRef is set on every Fence of a delegated Machine. With
	// DelegatedUpToEpoch the Fence is central's, of that assignment: every
	// backend records its delegation as ended, also one that never knew it.
	// Without, it is a cell's, of one execution of the assignment, and never
	// ends the delegation.
	// +optional
	AssignmentRef *AssignmentReference `json:"assignmentRef,omitempty"`
	// Network fences the Machine's interfaces up to Epoch, or up to the
	// epoch of a burned migration target above it that the epoch's recovery
	// cuts off too, at most BurnedUpToEpoch.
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
	// HostAddresses are the storage-network addresses (plain IPs, never CIDRs)
	// of the host the epoch ran on, copied from its central instance's
	// status.hostAddresses. They are set when that host is lost as a whole:
	// reason is HostLost or CellLost, or it is Manual and the instance showed
	// its host's loss, or was on a Lost cell whose exclusion is confirmed, when
	// the Fence was made. A volume's enforcer passes them
	// on (the ERI FenceRequest's host_addresses), so a backend that can cuts
	// off every client at them, not only the fenced holders. A network's does not:
	// no network fences by address. They
	// are never set for a live host (any other Manual Fence): fencing its
	// addresses would cut off healthy workloads on it. Nor are they added for a
	// host that is lost after the Fence was made: a VolumeRuntime that fences by
	// address alone then waits for an operator (HostExclusionRequired).
	// +optional
	// +listType=atomic
	HostAddresses []string `json:"hostAddresses,omitempty"`
	// HostExclusionRequired is set when the host the epoch ran on is lost and
	// nobody vouched for its exclusion (HostLost, and Manual for a lost host),
	// whether or not an address of it is known. An enforcer that cannot tell
	// that the host is cut off then does not report Enforced, until an operator
	// confirms the exclusion on the Fence (AnnotationHostExclusionConfirmed) or, with
	// CellLost, did so for the cell. It is also set, and never taken back, once the
	// host is lost after the Fence was made, and for Manual whatever is known of the host
	// if an interface requires host fencing and its network does not cut off the
	// interface itself: only the operator can tell then that the VM ended there.
	// +optional
	HostExclusionRequired bool `json:"hostExclusionRequired,omitempty"`
	// LostHosts are hosts that the fenced epochs ran on and that are lost as a
	// whole, each with the generation of the binding. A provider that ends host
	// generations (eri.ectobase.dev/generation-fencing) ends exactly these, and so
	// cuts off everything the host has of it. So a host is named only once its
	// generation is over: the hostwatch said so (status.endedHostGeneration of an
	// instance), or an operator confirmed the exclusion of its Lost cell. A host
	// that is lost later is added.
	// +optional
	// +listType=atomic
	LostHosts []HostReference `json:"lostHosts,omitempty"`
	// CellLost is set by central when every cell that the fenced epochs ran in is
	// Lost and an operator confirmed the exclusion of each. A provider that ends
	// host generations then ends all that it has on record for them.
	// +optional
	CellLost bool `json:"cellLost,omitempty"`
}

// FenceNetwork is the network part of a Fence: subjects {machineUID,
// interface}, fenced up to UpToEpoch.
type FenceNetwork struct {
	MachineUID types.UID `json:"machineUID"`
	UpToEpoch  int64     `json:"upToEpoch"`
	// +optional
	// +listType=set
	Interfaces []string `json:"interfaces,omitempty"`
	// Plugins says, per network plugin (an enforcer of the Fence: a network
	// provider's enforcer is its plugin name), which of Interfaces its
	// networkprovider fences: each interface belongs to every plugin with a
	// grant on it, at least one. Unset, every network enforcer fences every
	// interface.
	// +optional
	// +listType=map
	// +listMapKey=plugin
	Plugins []FenceNetworkPlugin `json:"plugins,omitempty"`
}

// FenceNetworkPlugin is the interfaces of a Fence one network plugin's
// networkprovider fences.
type FenceNetworkPlugin struct {
	Plugin string `json:"plugin"`
	// +listType=set
	Interfaces []string `json:"interfaces"`
}

// FenceVolume is one volume of a Fence.
type FenceVolume struct {
	VolumeUID types.UID `json:"volumeUID"`
	UpToEpoch int64     `json:"upToEpoch"`
	// Pool is the VolumePool whose volumeprovider enforces it.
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
	// ObservedGeneration is the metadata.generation of the Fence that the enforcer
	// read and made its calls from: the number of the Fence's spec, not the
	// generation of a host. A Fence that takes a further lost host gets another
	// number, and an entry with an older one no longer counts: the enforcer acts
	// again. An entry never goes back to an older number.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Fence cuts one epoch of one Machine off at the shared backends. It is named
// <machine>.e<epoch>. Central's is owned by the Machine; a cell makes its own for
// an execution of a delegated Machine, owned by the assignment's copy. Neither is
// copied to the other side.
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
