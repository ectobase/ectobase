// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// FenceReason is why an epoch is cut off.
type FenceReason string

const (
	// FenceReasonHostLost: the host is lost. The cell makes the Fence.
	FenceReasonHostLost FenceReason = "HostLost"
	// FenceReasonCellLost: the cell is lost. Central makes the Fence.
	FenceReasonCellLost FenceReason = "CellLost"
	// FenceReasonManual: an operator asked for it with an annotation on the Machine.
	// Central makes the Fence.
	FenceReasonManual FenceReason = "Manual"
	// FenceReasonReleaseUnsure: the epoch was given up, and its host does not know whether
	// every write arrived, or did not let go in time. Or a live migration to another cell
	// was given up, and nobody can say whether the guest left.
	//
	// The host is alive, so only the epoch is cut off, not the host.
	FenceReasonReleaseUnsure FenceReason = "ReleaseUnsure"
)

// FenceEnforcerPhase is how far an enforcer is.
type FenceEnforcerPhase string

const (
	// FenceEnforcerEnforced: the backend has cut the epoch off.
	FenceEnforcerEnforced FenceEnforcerPhase = "Enforced"
	// FenceEnforcerFailed: the backend refused. The enforcer tries again.
	FenceEnforcerFailed FenceEnforcerPhase = "Failed"
)

// FenceBlock is what a backend still blocks for a Fence. The highest fenced epoch does not
// count: the backend keeps that for good, and an old run stays refused.
type FenceBlock string

const (
	// FenceBlockStands: the backend still blocks something, for example the addresses of
	// the host, until the enforcer lifts it.
	FenceBlockStands FenceBlock = "Stands"
	// FenceBlockEndsByItself: the backend still blocks something, and stops by itself once
	// no client is left.
	FenceBlockEndsByItself FenceBlock = "EndsByItself"
	// FenceBlockLifted: the backend blocks nothing.
	FenceBlockLifted FenceBlock = "Lifted"
)

// FenceSpec says what is cut off, for one epoch of one Machine. It names only what that
// epoch had. It never changes, except that hostExclusionRequired and cellLost may be set
// later.
type FenceSpec struct {
	// MachineRef is the Machine.
	MachineRef MachineReference `json:"machineRef"`
	// Epoch is the epoch that is cut off, with every earlier one.
	Epoch int64 `json:"epoch"`
	// Reason is HostLost, CellLost, Manual or ReleaseUnsure.
	Reason FenceReason `json:"reason"`
	// BurnedUpToEpoch, if set, is above epoch: attempts to migrate the Machine used epochs
	// up to this one. They are cut off too, and never used again.
	// +optional
	BurnedUpToEpoch int64 `json:"burnedUpToEpoch,omitempty"`
	// DelegatedUpToEpoch is set on a Fence of central. It is the end of the assignment's
	// range: all of the range is cut off, and the delegation ends at every backend.
	// +optional
	DelegatedUpToEpoch int64 `json:"delegatedUpToEpoch,omitempty"`
	// AssignmentRef is the assignment that the epoch belongs to. If delegatedUpToEpoch is
	// not set, the Fence is a cell's and cuts off one execution. The delegation then goes
	// on.
	// +optional
	AssignmentRef *AssignmentReference `json:"assignmentRef,omitempty"`
	// Network says which interfaces are cut off.
	// +optional
	Network *FenceNetwork `json:"network,omitempty"`
	// Volumes are the volumes that are cut off, each up to its own epoch. A volume that
	// has moved between two VolumePools can be named once for each.
	// +optional
	// +listType=atomic
	Volumes []FenceVolume `json:"volumes,omitempty"`
	// Enforcers have to report Enforced before the Fence is Complete. The name of a
	// storage provider is volumepool/<pool>, that of a network provider the name of its
	// NetworkPlugin.
	// +optional
	// +listType=set
	Enforcers []string `json:"enforcers,omitempty"`
	// HostAddresses are the storage addresses of a lost host, as plain IP addresses. A
	// storage backend that can cuts off every client at them, not only this VM. Networks
	// do not use them.
	//
	// They are set only if the host was lost when the Fence was made. For a host that is
	// alive they are left out, because that would cut off the healthy VMs on it. If the
	// host is lost only later, they are not added, and hostExclusionRequired is set.
	// +optional
	// +listType=atomic
	HostAddresses []string `json:"hostAddresses,omitempty"`
	// HostExclusionRequired: the host is lost, or did not let go in time, and nobody has
	// confirmed that it is off. A storage provider that cannot tell that the host is cut
	// off then does not report Enforced.
	//
	// That ends once an operator confirms on the Fence that the host is off
	// (runtime.ectobase.dev/host-exclusion-confirmed), or a host that is alive lets go.
	// Networks do not wait for it: they cut an interface off on any host.
	// +optional
	HostExclusionRequired bool `json:"hostExclusionRequired,omitempty"`
	// CellLost: every cell that ran the epoch is lost, and an operator has confirmed for
	// each that its hosts are off. No enforcer waits for that any more.
	// +optional
	CellLost bool `json:"cellLost,omitempty"`
}

// FenceNetwork says which interfaces of a Machine are cut off.
type FenceNetwork struct {
	// MachineUID is the UID of the Machine.
	MachineUID types.UID `json:"machineUID"`
	// Plugins says which network plugin has to cut off which of the interfaces.
	// +listType=map
	// +listMapKey=plugin
	Plugins []FenceNetworkPlugin `json:"plugins"`
}

// FenceNetworkPlugin is a network plugin and its interfaces.
type FenceNetworkPlugin struct {
	// Plugin is the name of the NetworkPlugin.
	Plugin string `json:"plugin"`
	// Interfaces are the interfaces, each once.
	// +listType=map
	// +listMapKey=name
	Interfaces []FenceInterface `json:"interfaces"`
}

// FenceInterface is an interface and up to which of its epochs it is cut off. An interface
// that was added to a running VM has epochs of its own.
type FenceInterface struct {
	// Name is the name of the interface in the Machine.
	Name string `json:"name"`
	// UpToEpoch is the last epoch of the interface that is cut off.
	UpToEpoch int64 `json:"upToEpoch"`
}

// FenceVolume is a volume and up to which of its epochs it is cut off.
type FenceVolume struct {
	// VolumeUID is the UID of the Volume.
	VolumeUID types.UID `json:"volumeUID"`
	// UpToEpoch is the last epoch of the Volume that is cut off. It is not an epoch of the
	// Machine.
	UpToEpoch int64 `json:"upToEpoch"`
	// Pool is the VolumePool whose provider does it.
	Pool string `json:"pool"`
}

// FenceStatus is how far the Fence is.
type FenceStatus struct {
	// Enforcers has one entry for each enforcer, which only that one writes.
	// +optional
	// +listType=map
	// +listMapKey=name
	Enforcers []FenceEnforcerStatus `json:"enforcers,omitempty"`
	// Conditions are Complete, HostHealthy and Lifted. The controller that made the Fence
	// writes them, in central or in the cell.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Cells has, on a Fence of central, one entry for each cell that has nothing left of
	// what is cut off. The agent of that cell writes it. A cell in which the Host was
	// deleted writes none, since nobody can say then that the host let go.
	// +optional
	// +listType=map
	// +listMapKey=name
	Cells []FenceCellStatus `json:"cells,omitempty"`
}

// FenceCellStatus is a cell's word that nothing is left there.
type FenceCellStatus struct {
	// Name of the ComputeCell.
	Name string `json:"name"`
	// UID of the ComputeCell.
	UID types.UID `json:"uid"`
	// ObservedGeneration is the metadata.generation of the Fence that the cell agent has read.
	ObservedGeneration int64 `json:"observedGeneration"`
}

// FenceEnforcerStatus is the report of one enforcer.
type FenceEnforcerStatus struct {
	// Name of the enforcer, as in spec.enforcers.
	Name string `json:"name"`
	// Phase is Enforced or Failed.
	Phase FenceEnforcerPhase `json:"phase"`
	// Message says why it failed, or what it waits for.
	// +optional
	Message string `json:"message,omitempty"`
	// Block is what the backend still blocks once the epoch is cut off. The Fence goes
	// once this is Lifted for every enforcer. After the Machine is gone, EndsByItself is
	// enough. Empty means that the enforcer has not said it yet.
	// +optional
	Block FenceBlock `json:"block,omitempty"`
	// ObservedGeneration is the metadata.generation of the Fence that the enforcer has
	// read. If the spec changes afterwards, the entry no longer counts, and the enforcer
	// acts again.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Fence cuts one epoch of a Machine off from its volumes and its networks. Once it is
// Complete, nothing that still runs at that epoch can write or send, wherever it is. Only
// then does a later epoch start.
//
// A cell makes one for an execution whose host is lost or does not let go. Central makes
// one for an assignment whose cell is lost, or if an operator asks for it. Neither is
// copied to the other side. The name is <machine>.e<epoch>.<uid>, with the
// beginning of the Machine's UID.
//
// A Fence goes by itself once the epoch is over and nothing is blocked any more. It may
// outlive its Machine until then.
//
// An operator can delete it earlier. What it blocks is then lifted once HostHealthy is
// True, or if the operator confirmed that the host is off
// (runtime.ectobase.dev/host-exclusion-confirmed), or ordered it whatever the host does
// (runtime.ectobase.dev/force-lift). Until then the deletion waits.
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
