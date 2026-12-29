// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// NetworkAttachmentSpec says which interface of which instance it is for, and which
// provider serves it.
type NetworkAttachmentSpec struct {
	// ClassName is the NetworkAttachmentClass, which selected the provider.
	ClassName    string
	InstanceName string
	// InstanceUID is the UID of that instance. In a cell, on the copy of an assignment's
	// grant, it is still the UID that the assignment has in central. It never changes.
	InstanceUID types.UID
	Interface   string
	// BackendRef is the provider's own object that the Machine names, unchanged. It is in
	// central only.
	BackendRef *TypedObjectReference
	CellRef    *CellObjectReference
	Epoch      int64
	Mode       GrantMode
	// PluginRef is the NetworkPlugin that serves the grant. The first grant of an
	// interface takes it from the NetworkAttachmentClass, and each later one from the
	// grant before. It never changes. No host takes a grant without one.
	PluginRef *NetworkPluginReference
	// Selectors are the conditions of the NetworkAttachmentClass that the plugin on the
	// host has to meet, all of them. They are taken over together with pluginRef and never
	// change.
	Selectors []NetworkPluginSelector
	// DeviceKinds are the kinds of device that are allowed. Empty allows any that the
	// plugin and the host's machine runtime have in common. They are taken over together
	// with pluginRef and never change.
	DeviceKinds []DeviceKind
	// LiveMigration is whether the NetworkAttachmentClass allows a live migration. The
	// provider has to support it too (status.liveMigration). It is taken over together
	// with pluginRef and never changes.
	LiveMigration bool
	// Delegation is, on a grant of an assignment, the range of the interface's epochs that
	// the cell may use. It is set on no other grant.
	Delegation *EpochDelegation
	// AssignmentRef is, on a grant of an execution, the assignment and the grant there
	// that this one comes from. It is set on no other grant and never changes.
	AssignmentRef *GrantAssignmentReference
}

// PluginName is the name of the plugin that serves the grant, "" when it
// pins none.
func (s *NetworkAttachmentSpec) PluginName() string {
	if s.PluginRef == nil {
		return ""
	}
	return s.PluginRef.Name
}

// MaxNetworkBindingSize is how many bytes the data of a network binding has at most: 4096.
const MaxNetworkBindingSize = 4096

// NetworkBinding is where a host has attached an interface. Only the network provider
// understands it. For example, it tells the backend on which node and port the VM is.
type NetworkBinding struct {
	// Data is what the network plugin on the host answered, 4096 bytes at most. ectobase
	// does not look into it.
	Data []byte
	// Epoch is the spec.epoch of the grant at which it was attached.
	Epoch int64
}

// NetworkAttachmentStatus is how far the grant is. The network provider writes it, except
// for binding and hostBinding. Those are only on the grant of an execution, in the cell.
type NetworkAttachmentStatus struct {
	// Phase is Pending, Constrained or Ready. Empty means Pending.
	Phase GrantPhase
	// AllowedTopology are the cells in which the provider can serve the grant, as
	// selectors over the labels of the ComputeCells. One of them has to match. Empty means
	// any cell, once the phase is Constrained.
	AllowedTopology []metav1.LabelSelector
	// Context is what the network plugin on the host needs to attach the interface. Only
	// the provider understands it. It is written before the grant becomes Ready.
	Context []byte
	// LiveMigration: the provider can serve the interface on two hosts at once, as a live
	// migration needs it.
	LiveMigration bool
	// PromotedEpoch is the epoch at which the provider made this host the active one after
	// a live migration.
	PromotedEpoch int64
	// Binding is where the host has attached the interface. Its computelet writes it once
	// the VM exists.
	Binding *NetworkBinding
	// HostBinding is the host that the grant is bound to. The cell controller manager
	// writes it. It is only ever replaced by one with a higher revision.
	HostBinding *HostBinding
	// CommittedEpoch is the epoch at which the provider last told its backend the binding.
	CommittedEpoch int64
	// CommittedBinding is the binding that the provider last told its backend. The grant
	// is Ready for the present binding only if the two are the same.
	CommittedBinding *NetworkBinding
	// Conditions are Ready, Delegated on a grant of an assignment, and ProviderAvailable
	// while no provider serves the plugin.
	Conditions []metav1.Condition
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachment allows an instance to use one network interface. It is a grant: the
// network provider prepares the interface for the epoch in it, and the host attaches the
// VM by it.
//
// An assignment has one for each interface. It delegates epochs, and no host uses it. In
// the cell each execution gets its own.
type NetworkAttachment struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   NetworkAttachmentSpec
	Status NetworkAttachmentStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachmentList is a list of NetworkAttachment objects.
type NetworkAttachmentList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []NetworkAttachment
}
