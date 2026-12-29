// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// FenceReason is why an epoch is cut off.
type FenceReason string

const (
	FenceReasonHostLost FenceReason = "HostLost"
	FenceReasonCellLost FenceReason = "CellLost"
	FenceReasonManual   FenceReason = "Manual"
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
	FenceEnforcerEnforced FenceEnforcerPhase = "Enforced"
	FenceEnforcerFailed   FenceEnforcerPhase = "Failed"
)

// FenceBlock is what a backend still blocks for a Fence. The highest fenced epoch does not
// count: the backend keeps that for good, and an old run stays refused.
type FenceBlock string

const (
	FenceBlockStands       FenceBlock = "Stands"
	FenceBlockEndsByItself FenceBlock = "EndsByItself"
	FenceBlockLifted       FenceBlock = "Lifted"
)

// FenceName is the name of the Fence of an epoch of m: the name of the instance it
// fences, and the beginning of the Machine's UID. A Fence may outlive its Machine, and
// must not have the name that a later Machine of the same name needs.
func FenceName(m MachineReference, epoch int64) string {
	uid := string(m.UID)
	return fmt.Sprintf("%s.e%d.%s", m.Name, epoch, strings.Trim(uid[:min(len(uid), 8)], "-."))
}

// DecisionFenceName is the name of the Fence by which central has a backend say who has m
// after a live migration to epoch. It is of no assignment, and may still stand when that
// epoch's range needs a Fence of its own.
func DecisionFenceName(m MachineReference, epoch int64) string {
	return FenceName(m, epoch) + "-decides"
}

// FenceSpec says what is cut off, for one epoch of one Machine. It names only what that
// epoch had. It never changes, except that hostExclusionRequired and cellLost may be set
// later.
type FenceSpec struct {
	MachineRef MachineReference
	// Epoch is the epoch that is cut off, with every earlier one.
	Epoch  int64
	Reason FenceReason
	// BurnedUpToEpoch, if set, is above epoch: attempts to migrate the Machine used epochs
	// up to this one. They are cut off too, and never used again.
	BurnedUpToEpoch int64
	// DelegatedUpToEpoch is set on a Fence of central. It is the end of the assignment's
	// range: all of the range is cut off, and the delegation ends at every backend.
	DelegatedUpToEpoch int64
	// AssignmentRef is the assignment that the epoch belongs to. If delegatedUpToEpoch is
	// not set, the Fence is a cell's and cuts off one execution. The delegation then goes
	// on.
	AssignmentRef *AssignmentReference
	// Network says which interfaces are cut off.
	Network *FenceNetwork
	// Volumes are the volumes that are cut off, each up to its own epoch. A volume that
	// has moved between two VolumePools can be named once for each.
	Volumes []FenceVolume
	// Enforcers have to report Enforced before the Fence is Complete. The name of a
	// storage provider is volumepool/<pool>, that of a network provider the name of its
	// NetworkPlugin.
	Enforcers []string
	// HostAddresses are the storage addresses of a lost host, as plain IP addresses. A
	// storage backend that can cuts off every client at them, not only this VM. Networks
	// do not use them.
	//
	// They are set only if the host was lost when the Fence was made. For a host that is
	// alive they are left out, because that would cut off the healthy VMs on it. If the
	// host is lost only later, they are not added, and hostExclusionRequired is set.
	HostAddresses []string
	// HostExclusionRequired: the host is lost, or did not let go in time, and nobody has
	// confirmed that it is off. A storage provider that cannot tell that the host is cut
	// off then does not report Enforced.
	//
	// That ends once an operator confirms on the Fence that the host is off
	// (runtime.ectobase.dev/host-exclusion-confirmed), or a host that is alive lets go.
	// Networks do not wait for it: they cut an interface off on any host.
	// +optional
	HostExclusionRequired bool
	// CellLost: every cell that ran the epoch is lost, and an operator has confirmed for
	// each that its hosts are off. No enforcer waits for that any more.
	CellLost bool
}

// FenceNetwork says which interfaces of a Machine are cut off.
type FenceNetwork struct {
	MachineUID types.UID
	// Plugins says which network plugin has to cut off which of the interfaces.
	Plugins []FenceNetworkPlugin
}

// FenceNetworkPlugin is a network plugin and its interfaces.
type FenceNetworkPlugin struct {
	Plugin     string
	Interfaces []FenceInterface
}

// FenceInterface is an interface and up to which of its epochs it is cut off. An interface
// that was added to a running VM has epochs of its own.
type FenceInterface struct {
	Name      string
	UpToEpoch int64
}

// FenceVolume is a volume and up to which of its epochs it is cut off.
type FenceVolume struct {
	VolumeUID types.UID
	UpToEpoch int64
	// Pool is the VolumePool whose provider does it.
	Pool string
}

// FenceStatus is how far the Fence is.
type FenceStatus struct {
	// Enforcers has one entry for each enforcer, which only that one writes.
	Enforcers []FenceEnforcerStatus
	// Conditions are Complete, HostHealthy and Lifted. The controller that made the Fence
	// writes them, in central or in the cell.
	Conditions []metav1.Condition
	// Cells has, on a Fence of central, one entry for each cell that has nothing left of
	// what is cut off. The agent of that cell writes it. A cell in which the Host was
	// deleted writes none, since nobody can say then that the host let go.
	Cells []FenceCellStatus
}

// FenceCellStatus is a cell's word that nothing is left there.
type FenceCellStatus struct {
	Name string
	UID  types.UID
	// ObservedGeneration is the metadata.generation of the Fence that the cell agent has read.
	ObservedGeneration int64
}

// FenceEnforcerStatus is the report of one enforcer.
type FenceEnforcerStatus struct {
	Name    string
	Phase   FenceEnforcerPhase
	Message string
	// Block is what the backend still blocks once the epoch is cut off. The Fence goes
	// once this is Lifted for every enforcer. After the Machine is gone, EndsByItself is
	// enough. Empty means that the enforcer has not said it yet.
	Block FenceBlock
	// ObservedGeneration is the metadata.generation of the Fence that the enforcer has
	// read. If the spec changes afterwards, the entry no longer counts, and the enforcer
	// acts again.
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
